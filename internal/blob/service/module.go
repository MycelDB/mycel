package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	blobmodel "github.com/myceldb/mycel/internal/blob/model"
	blobstorage "github.com/myceldb/mycel/internal/blob/storage"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/fsperm"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	runtime "github.com/myceldb/mycel/internal/runtime"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	usageservice "github.com/myceldb/mycel/internal/usage/service"
	"github.com/myceldb/mycel/internal/wal"
)

const sniffLen = 512

type usageDeltaApplier interface {
	ApplyDelta(context.Context, usageservice.Delta) error
	ReserveDeltaForAdmission(context.Context, usageservice.Delta) (func(), error)
}

type Module struct {
	mu                  sync.Mutex
	dataDir             string
	metaDir             string
	stores              map[string]*blobstorage.Store
	config              Config
	s3Store             *s3PayloadStore
	logger              *slog.Logger
	refCounter          RefCounter
	gate                *quiesce.Gate
	wal                 *wal.Manager
	walProgress         wal.AppliedLSNStore
	walWaiter           *wal.ApplyWaiter
	encryption          *encryption.Service
	writeAllowed        func() error
	usageAccounting     usageDeltaApplier
	raftGroups          *consensus.MultiGroup
	raftPartitionCount  uint32
	raftLocalNode       consensus.NodeID
	raftNodeAddrs       []string
	raftClusterID       string
	raftAppliedCommands map[string]struct{}

	raftBackendClient backend.Client
}

func NewModule(refCounter RefCounter, configs ...Config) *Module {
	cfg := Config{}
	if len(configs) > 0 {
		cfg = configs[0]
	}
	return &Module{stores: map[string]*blobstorage.Store{}, config: effectiveBlobConfig(cfg), refCounter: refCounter, gate: quiesce.NewGate(ModuleName)}
}

func (m *Module) Name() string { return ModuleName }

func (m *Module) WithUsageAccounting(usage usageDeltaApplier) *Module {
	m.usageAccounting = usage
	return m
}

func (m *Module) Init(ctx context.Context, host runtime.Host) runtime.InitResult {
	m.logger = host.Log()
	m.config = effectiveBlobConfig(m.config)
	if err := validateBlobConfig(m.config); err != nil {
		return runtime.Abort(ModuleName, "config", "validate blob storage configuration", err)
	}
	m.dataDir = filepath.Join(host.DataDir(), "blobs")
	m.metaDir = filepath.Join(host.DataDir(), "blob_meta")
	for _, dir := range []string{m.dataDir, m.metaDir} {
		if err := os.MkdirAll(dir, fsperm.PrivateDir); err != nil {
			return runtime.Abort(ModuleName, "storage", "create blob data directory", err)
		}
	}
	if m.stores == nil {
		m.stores = map[string]*blobstorage.Store{}
	}
	if m.raftAppliedCommands == nil {
		m.raftAppliedCommands = map[string]struct{}{}
	}
	if provider, ok := host.(runtime.EncryptionProvider); ok {
		m.encryption = provider.EncryptionService()
	}
	if isObjectStoreBackend(m.config.Backend) && m.s3Store == nil {
		store, err := newS3PayloadStore(ctx, m.config, filepath.Join(m.dataDir, "_object_store_staging"), m.encryption)
		if err != nil {
			return runtime.Abort(ModuleName, "storage", "initialize object store blob backend", err)
		}
		m.s3Store = store
	}
	m.loadRaftAppliedCommands()
	if provider, ok := host.(runtime.WALProvider); ok {
		m.wal = provider.WALManager()
		m.walProgress = provider.WALProgressStore()
		m.walWaiter = provider.WALWaiterStore()
		if registry := provider.WALRegistryStore(); registry != nil {
			if err := registry.Register(recordTypeBlobMetaPut, wal.ApplierFunc(m.applyBlobMetaPut)); err != nil {
				return runtime.Abort(ModuleName, "wal", "register blob metadata put WAL applier", err)
			}
			if err := registry.Register(recordTypeBlobMetaDelete, wal.ApplierFunc(m.applyBlobMetaDelete)); err != nil {
				return runtime.Abort(ModuleName, "wal", "register blob metadata delete WAL applier", err)
			}
		}
	}
	m.writeAllowed = func() error { return nil }
	if m.gate == nil {
		m.gate = quiesce.NewGate(ModuleName)
	}
	if registrar, ok := host.(runtime.QuiesceRegistrar); ok {
		if err := registrar.RegisterQuiesceParticipant(m.gate); err != nil {
			return runtime.Abort(ModuleName, "quiesce", "register blob quiesce participant", err)
		}
	}
	logBlobBackend(host.Log(), m.config, m.dataDir)
	return runtime.OK(ModuleName)
}

func (m *Module) UploadBlob(ctx context.Context, input UploadInput) (blobmodel.BlobMeta, error) {
	release, err := m.enterWrite(ctx)
	if err != nil {
		return blobmodel.BlobMeta{}, err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return blobmodel.BlobMeta{}, err
	}
	spaceID := strings.TrimSpace(input.SpaceID)
	domainID := strings.TrimSpace(input.DomainID)
	if spaceID == "" || input.Reader == nil {
		return blobmodel.BlobMeta{}, fmt.Errorf("%w: space_id and reader are required", ErrInvalidInput)
	}
	head := make([]byte, sniffLen)
	n, err := io.ReadFull(input.Reader, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return blobmodel.BlobMeta{}, err
	}
	head = head[:n]
	mimeType := normalizeMimeType(http.DetectContentType(head))
	id, size, payload, err := m.putPayload(ctx, spaceID, domainID, mimeType, io.MultiReader(bytes.NewReader(head), input.Reader))
	if err != nil {
		return blobmodel.BlobMeta{}, mapStorageError(err)
	}
	blobID := string(id)
	metas, err := m.loadSpaceMeta(spaceID)
	if err != nil {
		return blobmodel.BlobMeta{}, err
	}
	metaKey := blobMetaStorageKey(blobmodel.BlobMeta{SpaceID: spaceID, DomainID: domainID, BlobID: blobID})
	if existing, ok := metas[metaKey]; ok {
		if !samePayloadLocation(descriptorFromMeta(existing), payload) {
			if err := m.deletePayload(ctx, payload); err != nil && isObjectStoreBackend(payloadBackend(payload)) {
				m.logBestEffortPayloadDeleteFailure(payload, err)
			}
		}
		// Keep original create time and size/digest, but refresh client-declared metadata.
		// Replacing the descriptor also clears a stale invalid-payload marker after a
		// successful re-upload or repair of the content-addressed payload.
		existing.Payload = &payload
		existing.MimeType = firstNonEmpty(existing.MimeType, mimeType)
		existing.DomainID = firstNonEmpty(existing.DomainID, domainID)
		if strings.TrimSpace(input.DeclaredMimeType) != "" {
			existing.DeclaredMimeType = strings.TrimSpace(input.DeclaredMimeType)
		}
		if strings.TrimSpace(input.OriginalFilename) != "" {
			existing.OriginalFilename = filepath.Base(input.OriginalFilename)
		}
		if m.raftGroups != nil {
			return m.commitMetaPutRaft(ctx, existing)
		}
		if m.wal != nil {
			return m.commitMetaPut(ctx, existing)
		}
		if err := m.applyMetaPutWithUsageAdmission(ctx, existing, blobUsageLocalMutationID("put", existing)); err != nil {
			return blobmodel.BlobMeta{}, err
		}
		return existing, nil
	}
	meta := blobmodel.BlobMeta{BlobID: blobID, SpaceID: spaceID, DomainID: domainID, Digest: "sha256:" + blobID, SizeBytes: size, MimeType: mimeType, DeclaredMimeType: strings.TrimSpace(input.DeclaredMimeType), OriginalFilename: filepath.Base(strings.TrimSpace(input.OriginalFilename)), CreateTime: time.Now().UTC(), Payload: &payload}
	if m.raftGroups != nil {
		return m.commitMetaPutRaft(ctx, meta)
	}
	if m.wal != nil {
		return m.commitMetaPut(ctx, meta)
	}
	if err := m.applyMetaPutWithUsageAdmission(ctx, meta, blobUsageLocalMutationID("put", meta)); err != nil {
		return blobmodel.BlobMeta{}, err
	}
	return meta, nil
}

func (m *Module) GetBlob(ctx context.Context, spaceID string, blobID string) (blobmodel.BlobMeta, error) {
	return m.getBlob(ctx, strings.TrimSpace(spaceID), "", strings.TrimSpace(blobID))
}

func (m *Module) GetBlobInDomain(ctx context.Context, spaceID string, domainID string, blobID string) (blobmodel.BlobMeta, error) {
	return m.getBlob(ctx, strings.TrimSpace(spaceID), strings.TrimSpace(domainID), strings.TrimSpace(blobID))
}

func (m *Module) getBlob(ctx context.Context, spaceID string, domainID string, blobID string) (blobmodel.BlobMeta, error) {
	if err := ctx.Err(); err != nil {
		return blobmodel.BlobMeta{}, err
	}
	var meta blobmodel.BlobMeta
	var err error
	if domainID != "" {
		meta, err = m.metaInDomain(spaceID, domainID, blobID)
	} else {
		meta, err = m.meta(spaceID, blobID)
	}
	if err != nil {
		return blobmodel.BlobMeta{}, err
	}
	desc := descriptorFromMeta(meta)
	if desc.State == blobmodel.PayloadStateInvalid {
		return blobmodel.BlobMeta{}, fmt.Errorf("%w: %s", ErrPayloadUnavailable, payloadInvalidReason(meta))
	}
	exists, err := m.payloadExists(ctx, desc)
	if err != nil {
		return blobmodel.BlobMeta{}, mapStorageError(err)
	}
	if !exists {
		return blobmodel.BlobMeta{}, ErrNotFound
	}
	return meta, nil
}

func (m *Module) OpenBlob(ctx context.Context, spaceID string, blobID string) (blobmodel.BlobMeta, io.ReadCloser, error) {
	return m.openBlob(ctx, spaceID, "", blobID)
}

func (m *Module) OpenBlobInDomain(ctx context.Context, spaceID string, domainID string, blobID string) (blobmodel.BlobMeta, io.ReadCloser, error) {
	return m.openBlob(ctx, spaceID, domainID, blobID)
}

func (m *Module) openBlob(ctx context.Context, spaceID string, domainID string, blobID string) (blobmodel.BlobMeta, io.ReadCloser, error) {
	meta, err := m.getBlob(ctx, strings.TrimSpace(spaceID), strings.TrimSpace(domainID), strings.TrimSpace(blobID))
	if err != nil {
		return blobmodel.BlobMeta{}, nil, err
	}
	reader, err := m.openPayload(ctx, descriptorFromMeta(meta))
	if err != nil {
		return blobmodel.BlobMeta{}, nil, mapStorageError(err)
	}
	return meta, reader, nil
}

func (m *Module) DeleteBlob(ctx context.Context, spaceID string, blobID string) (string, error) {
	return m.deleteBlob(ctx, spaceID, "", blobID)
}

func (m *Module) DeleteBlobInDomain(ctx context.Context, spaceID string, domainID string, blobID string) (string, error) {
	return m.deleteBlob(ctx, spaceID, domainID, blobID)
}

func (m *Module) deleteBlob(ctx context.Context, spaceID string, domainID string, blobID string) (string, error) {
	release, err := m.enterWrite(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	spaceID = strings.TrimSpace(spaceID)
	domainID = strings.TrimSpace(domainID)
	blobID = strings.TrimSpace(blobID)
	var meta blobmodel.BlobMeta
	if domainID != "" {
		meta, err = m.metaInDomain(spaceID, domainID, blobID)
	} else {
		meta, err = m.meta(spaceID, blobID)
	}
	if err != nil {
		return "", err
	}
	// Deleting an explicitly invalid payload must remain possible so that a
	// stale snapshot entry can be removed by a normal metadata command.
	if descriptorFromMeta(meta).State != blobmodel.PayloadStateInvalid {
		if _, err := m.getBlob(ctx, spaceID, domainID, blobID); err != nil {
			return "", err
		}
	}
	if m.refCounter != nil {
		count, err := m.refCounter.BlobRefCount(ctx, meta.SpaceID, meta.BlobID)
		if err != nil {
			return "", err
		}
		if count > 0 {
			return "", fmt.Errorf("%w: %s has %d graph references", ErrReferenced, meta.BlobID, count)
		}
	}
	if m.raftGroups != nil {
		if err := m.commitMetaDeleteRaft(ctx, meta.SpaceID, meta.DomainID, meta.BlobID); err != nil {
			return "", err
		}
		return meta.BlobID, nil
	}
	if m.wal != nil {
		if err := m.commitMetaDelete(ctx, meta.SpaceID, meta.DomainID, meta.BlobID); err != nil {
			return "", err
		}
		return meta.BlobID, nil
	}
	if err := m.applyMetaDeleteWithUsage(ctx, meta.SpaceID, meta.DomainID, meta.BlobID, blobUsageLocalMutationID("delete", meta)); err != nil {
		return "", err
	}
	return meta.BlobID, nil
}

func (m *Module) enterWrite(ctx context.Context) (func(), error) {
	if m.raftGroups == nil {
		if err := m.requireLocalWriteAllowed(); err != nil {
			return nil, err
		}
	}
	if m.gate == nil {
		return func() {}, nil
	}
	release, err := m.gate.Enter(ctx)
	if err != nil {
		return nil, quiesce.GRPCError(err)
	}
	return release, nil
}

func (m *Module) requireLocalWriteAllowed() error {
	if m.writeAllowed == nil {
		return nil
	}
	return m.writeAllowed()
}

func (m *Module) store(spaceID string) (*blobstorage.Store, error) {
	if strings.TrimSpace(spaceID) == "" {
		return nil, fmt.Errorf("%w: space_id is required", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if store := m.stores[spaceID]; store != nil {
		return store, nil
	}
	store, err := blobstorage.OpenWithConfig(filepath.Join(m.dataDir, spaceID), blobstorage.Config{Encryption: m.encryption})
	if err != nil {
		return nil, err
	}
	m.stores[spaceID] = store
	return store, nil
}

func (m *Module) meta(spaceID string, blobID string) (blobmodel.BlobMeta, error) {
	if spaceID == "" || blobID == "" {
		return blobmodel.BlobMeta{}, fmt.Errorf("%w: space_id and blob_id are required", ErrInvalidInput)
	}
	if _, err := domaingraph.BlobID(blobID).Bytes(); err != nil {
		return blobmodel.BlobMeta{}, fmt.Errorf("%w: invalid blob_id", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	metas, err := m.loadSpaceMetaLocked(spaceID)
	if err != nil {
		return blobmodel.BlobMeta{}, err
	}
	if meta, ok := metas[blobID]; ok {
		return meta, nil
	}
	for _, meta := range metas {
		if meta.BlobID == blobID {
			return meta, nil
		}
	}
	return blobmodel.BlobMeta{}, ErrNotFound
}

func (m *Module) metaInDomain(spaceID string, domainID string, blobID string) (blobmodel.BlobMeta, error) {
	if spaceID == "" || domainID == "" || blobID == "" {
		return blobmodel.BlobMeta{}, fmt.Errorf("%w: space_id, domain_id, and blob_id are required", ErrInvalidInput)
	}
	if _, err := domaingraph.BlobID(blobID).Bytes(); err != nil {
		return blobmodel.BlobMeta{}, fmt.Errorf("%w: invalid blob_id", ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	metas, err := m.loadSpaceMetaLocked(spaceID)
	if err != nil {
		return blobmodel.BlobMeta{}, err
	}
	key := blobMetaStorageKey(blobmodel.BlobMeta{DomainID: domainID, BlobID: blobID})
	if meta, ok := metas[key]; ok {
		return meta, nil
	}
	return blobmodel.BlobMeta{}, ErrNotFound
}

func (m *Module) loadSpaceMeta(spaceID string) (map[string]blobmodel.BlobMeta, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loadSpaceMetaLocked(spaceID)
}

func (m *Module) loadSpaceMetaLocked(spaceID string) (map[string]blobmodel.BlobMeta, error) {
	path := filepath.Join(m.metaDir, spaceID+".json")
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return map[string]blobmodel.BlobMeta{}, nil
		}
		return nil, err
	}
	var metas map[string]blobmodel.BlobMeta
	if err := json.Unmarshal(raw, &metas); err != nil {
		return nil, err
	}
	if metas == nil {
		metas = map[string]blobmodel.BlobMeta{}
	}
	return metas, nil
}

func blobMetaStorageKey(meta blobmodel.BlobMeta) string {
	blobID := strings.TrimSpace(meta.BlobID)
	domainID := strings.TrimSpace(meta.DomainID)
	if domainID == "" {
		return blobID
	}
	return domainID + "/" + blobID
}

func (m *Module) saveSpaceMetaLocked(spaceID string, metas map[string]blobmodel.BlobMeta) error {
	path := filepath.Join(m.metaDir, spaceID+".json")
	if err := os.MkdirAll(filepath.Dir(path), fsperm.PrivateDir); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(metas, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, fsperm.PrivateFile); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func mapStorageError(err error) error {
	if errors.Is(err, blobstorage.ErrNotFound) {
		return ErrNotFound
	}
	if errors.Is(err, blobstorage.ErrInvalidInput) {
		return ErrInvalidInput
	}
	return err
}

func normalizeMimeType(detected string) string {
	if idx := strings.Index(detected, ";"); idx >= 0 {
		detected = detected[:idx]
	}
	return strings.ToLower(strings.TrimSpace(detected))
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}
