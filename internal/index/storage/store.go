package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	indexflat "github.com/myceldb/mycel/internal/index/flat"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/projection"
)

const (
	manifestVersion           = uint32(1)
	mappingVersion            = uint32(1)
	manifestName              = "manifest.json"
	flatFileName              = "generation.mycelflat"
	hnswFileName              = "generation.mycelhnsw"
	mappingName               = "active.json"
	FlatMaterializerVersion   = "mycel-flat-v1"
	HNSWMaterializerVersion   = "mycel-hnsw-v1"
	VectorMaterializerVersion = "mycel-vector-v2"
	MaterializerVersion       = VectorMaterializerVersion
)

var (
	ErrCorruptArtifact     = errors.New("index storage: corrupt artifact")
	ErrGenerationNotFound  = errors.New("index storage: generation not found")
	ErrPublicationConflict = errors.New("index storage: publication conflict")
	ErrPinned              = errors.New("index storage: generation is pinned")
)

type GenerationHeader struct {
	Version                  uint32                               `json:"version"`
	GenerationID             indexmodel.IndexGenerationID         `json:"generation_id"`
	IndexVersionID           indexmodel.IndexVersionID            `json:"index_version_id"`
	PartitionID              indexmodel.IndexPartitionID          `json:"partition_id"`
	PartitionKey             string                               `json:"partition_key"`
	NodeID                   uint64                               `json:"node_id"`
	BuildEpoch               uint64                               `json:"build_epoch"`
	Algorithm                indexmodel.Algorithm                 `json:"algorithm"`
	BuildRevision            uint64                               `json:"build_revision"`
	AppliedRevision          uint64                               `json:"applied_revision"`
	DurableRevision          uint64                               `json:"durable_revision"`
	EmbeddingTypeID          string                               `json:"embedding_type_id"`
	EmbeddingTypeFingerprint string                               `json:"embedding_type_fingerprint"`
	ConfigurationFingerprint string                               `json:"configuration_fingerprint"`
	SecurityPopulation       indexmodel.SecurityPopulationBinding `json:"security_population"`
	EntryCount               uint64                               `json:"entry_count"`
	CreateTime               time.Time                            `json:"create_time"`
	Dimensions               uint32                               `json:"dimensions,omitempty"`
	Metric                   indexmodel.Metric                    `json:"metric,omitempty"`
	MaximumConnections       uint32                               `json:"maximum_connections,omitempty"`
	MaximumBaseConnections   uint32                               `json:"maximum_base_connections,omitempty"`
	ConstructionEffort       uint32                               `json:"construction_effort,omitempty"`
	NavigationMode           indexhnsw.NavigationMode             `json:"navigation_mode,omitempty"`
	NavigationNormalization  float64                              `json:"navigation_normalization,omitempty"`
	NeighborSelectionMode    indexhnsw.NeighborSelectionMode      `json:"neighbor_selection_mode,omitempty"`
	CandidateExtension       bool                                 `json:"candidate_extension,omitempty"`
	SegmentID                string                               `json:"segment_id,omitempty"`
	SegmentOrdinal           uint32                               `json:"segment_ordinal,omitempty"`
	SegmentCount             uint32                               `json:"segment_count,omitempty"`
	EntryPoint               uint32                               `json:"entry_point,omitempty"`
	MaximumLevel             uint8                                `json:"maximum_level,omitempty"`
}

type Manifest struct {
	Version             uint32                  `json:"version"`
	Header              GenerationHeader        `json:"header"`
	ProjectionID        projection.ProjectionID `json:"projection_id"`
	Scope               projection.Scope        `json:"scope"`
	ConfigurationEpoch  uint64                  `json:"configuration_epoch"`
	FencingEpoch        uint64                  `json:"fencing_epoch"`
	FileBytes           uint64                  `json:"file_bytes"`
	FileSHA256          string                  `json:"file_sha256"`
	HeaderSHA256        string                  `json:"header_sha256"`
	EntriesSHA256       string                  `json:"entries_sha256"`
	IDsSHA256           string                  `json:"ids_sha256,omitempty"`
	VectorsSHA256       string                  `json:"vectors_sha256,omitempty"`
	GraphSHA256         string                  `json:"graph_sha256,omitempty"`
	MaterializerVersion string                  `json:"materializer_version,omitempty"`
	ManifestDigest      string                  `json:"manifest_digest"`
	CreateTime          time.Time               `json:"create_time"`
}

type mappingEntry struct {
	GenerationID indexmodel.IndexGenerationID `json:"generation_id"`
	Epoch        uint64                       `json:"epoch"`
	State        indexmodel.GenerationState   `json:"state,omitempty"`
}

type mappingDocument struct {
	Version  uint32                                  `json:"version"`
	Entries  map[string]mappingEntry                 `json:"entries"`
	Fenced   map[string]indexmodel.IndexGenerationID `json:"fenced,omitempty"`
	Checksum string                                  `json:"checksum"`
}

type Store struct {
	mu            sync.Mutex
	root          string
	generations   string
	private       string
	quarantine    string
	mapping       mappingDocument
	pins          map[indexmodel.IndexGenerationID]uint64
	pendingDelete map[indexmodel.IndexGenerationID]bool
	privateBuilds map[string]struct{}
}

type BuildRequest struct {
	Header                     GenerationHeader
	EmbeddingIDs               []string
	HNSWGraph                  *indexhnsw.Graph
	ExpectedActiveGenerationID indexmodel.IndexGenerationID
	ProjectionID               projection.ProjectionID
	Scope                      projection.Scope
	ConfigurationEpoch         uint64
	FencingEpoch               uint64
}

type Publication struct {
	mu             sync.Mutex
	store          *Store
	privateDir     string
	manifest       Manifest
	expectedActive indexmodel.IndexGenerationID
	artifact       projection.ArtifactManifest
	activated      bool
	aborted        bool
	previous       *mappingEntry
	previousFenced *indexmodel.IndexGenerationID
}

type Handle struct {
	mu         sync.Mutex
	store      *Store
	manifest   Manifest
	flatReader *indexflat.Reader
	hnswReader *indexhnsw.Reader
	closed     bool
}

func (header GenerationHeader) Validate() error {
	switch header.Algorithm {
	case indexmodel.AlgorithmFlat:
		if header.Dimensions != 0 || header.Metric != "" || header.MaximumConnections != 0 || header.MaximumBaseConnections != 0 || header.ConstructionEffort != 0 || header.NavigationMode != "" || header.NavigationNormalization != 0 || header.NeighborSelectionMode != "" || header.CandidateExtension || header.SegmentID != "" || header.SegmentOrdinal != 0 || header.SegmentCount != 0 || header.EntryPoint != 0 || header.MaximumLevel != 0 {
			return errors.New("index storage: Flat header contains HNSW configuration")
		}
		return header.flat().Validate()
	case indexmodel.AlgorithmHNSW:
		return header.hnsw().Validate()
	default:
		return fmt.Errorf("index storage: unsupported algorithm %q", header.Algorithm)
	}
}

func (header GenerationHeader) flat() indexflat.Header {
	return indexflat.Header{
		Version: header.Version, GenerationID: header.GenerationID, IndexVersionID: header.IndexVersionID,
		PartitionID: header.PartitionID, PartitionKey: header.PartitionKey, NodeID: header.NodeID, BuildEpoch: header.BuildEpoch,
		Algorithm: header.Algorithm, BuildRevision: header.BuildRevision, AppliedRevision: header.AppliedRevision, DurableRevision: header.DurableRevision,
		EmbeddingTypeID: header.EmbeddingTypeID, EmbeddingTypeFingerprint: header.EmbeddingTypeFingerprint, ConfigurationFingerprint: header.ConfigurationFingerprint,
		SecurityPopulation: header.SecurityPopulation, EntryCount: header.EntryCount, CreateTime: header.CreateTime,
	}
}

func generationHeaderFromFlat(header indexflat.Header) GenerationHeader {
	return GenerationHeader{
		Version: header.Version, GenerationID: header.GenerationID, IndexVersionID: header.IndexVersionID,
		PartitionID: header.PartitionID, PartitionKey: header.PartitionKey, NodeID: header.NodeID, BuildEpoch: header.BuildEpoch,
		Algorithm: header.Algorithm, BuildRevision: header.BuildRevision, AppliedRevision: header.AppliedRevision, DurableRevision: header.DurableRevision,
		EmbeddingTypeID: header.EmbeddingTypeID, EmbeddingTypeFingerprint: header.EmbeddingTypeFingerprint, ConfigurationFingerprint: header.ConfigurationFingerprint,
		SecurityPopulation: header.SecurityPopulation, EntryCount: header.EntryCount, CreateTime: header.CreateTime,
	}
}

func (header GenerationHeader) hnsw() indexhnsw.Header {
	return indexhnsw.Header{
		Version: header.Version, GenerationID: header.GenerationID, IndexVersionID: header.IndexVersionID,
		PartitionID: header.PartitionID, PartitionKey: header.PartitionKey, NodeID: header.NodeID, BuildEpoch: header.BuildEpoch,
		Algorithm: header.Algorithm, BuildRevision: header.BuildRevision, AppliedRevision: header.AppliedRevision, DurableRevision: header.DurableRevision,
		EmbeddingTypeID: header.EmbeddingTypeID, EmbeddingTypeFingerprint: header.EmbeddingTypeFingerprint, ConfigurationFingerprint: header.ConfigurationFingerprint,
		SecurityPopulation: header.SecurityPopulation, Dimensions: header.Dimensions, Metric: header.Metric,
		MaximumConnections: header.MaximumConnections, MaximumBaseConnections: header.MaximumBaseConnections, ConstructionEffort: header.ConstructionEffort,
		NavigationMode: header.NavigationMode, NavigationNormalization: header.NavigationNormalization, NeighborSelectionMode: header.NeighborSelectionMode, CandidateExtension: header.CandidateExtension,
		SegmentID: header.SegmentID, SegmentOrdinal: header.SegmentOrdinal, SegmentCount: header.SegmentCount,
		EntryPoint: header.EntryPoint, MaximumLevel: header.MaximumLevel, EntryCount: header.EntryCount, CreateTime: header.CreateTime,
	}
}

func generationHeaderFromHNSW(header indexhnsw.Header) GenerationHeader {
	return GenerationHeader{
		Version: header.Version, GenerationID: header.GenerationID, IndexVersionID: header.IndexVersionID,
		PartitionID: header.PartitionID, PartitionKey: header.PartitionKey, NodeID: header.NodeID, BuildEpoch: header.BuildEpoch,
		Algorithm: header.Algorithm, BuildRevision: header.BuildRevision, AppliedRevision: header.AppliedRevision, DurableRevision: header.DurableRevision,
		EmbeddingTypeID: header.EmbeddingTypeID, EmbeddingTypeFingerprint: header.EmbeddingTypeFingerprint, ConfigurationFingerprint: header.ConfigurationFingerprint,
		SecurityPopulation: header.SecurityPopulation, Dimensions: header.Dimensions, Metric: header.Metric,
		MaximumConnections: header.MaximumConnections, MaximumBaseConnections: header.MaximumBaseConnections, ConstructionEffort: header.ConstructionEffort,
		NavigationMode: header.NavigationMode, NavigationNormalization: header.NavigationNormalization, NeighborSelectionMode: header.NeighborSelectionMode, CandidateExtension: header.CandidateExtension,
		SegmentID: header.SegmentID, SegmentOrdinal: header.SegmentOrdinal, SegmentCount: header.SegmentCount,
		EntryPoint: header.EntryPoint, MaximumLevel: header.MaximumLevel, EntryCount: header.EntryCount, CreateTime: header.CreateTime,
	}
}

func Open(ctx context.Context, root string) (*Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root = strings.TrimSpace(root)
	if root == "" {
		return nil, errors.New("index storage: root is required")
	}
	store := &Store{
		root: root, generations: filepath.Join(root, "generations"), private: filepath.Join(root, "private"), quarantine: filepath.Join(root, "quarantine"),
		pins: map[indexmodel.IndexGenerationID]uint64{}, pendingDelete: map[indexmodel.IndexGenerationID]bool{}, privateBuilds: map[string]struct{}{},
	}
	for _, directory := range []string{store.root, store.generations, store.private, store.quarantine} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return nil, err
		}
	}
	mapping, err := store.loadMapping()
	if err != nil {
		return nil, err
	}
	store.mapping = mapping
	if err := store.recover(ctx); err != nil {
		return nil, err
	}
	return store, nil
}

func (s *Store) BeginBuild(ctx context.Context, request BuildRequest) (*Publication, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	switch request.Header.Algorithm {
	case indexmodel.AlgorithmFlat:
		request.Header.Version = indexflat.FormatVersion
		request.Header.EntryCount = uint64(len(request.EmbeddingIDs))
		if request.HNSWGraph != nil {
			return nil, errors.New("index storage: Flat build cannot contain an HNSW graph")
		}
	case indexmodel.AlgorithmHNSW:
		if request.HNSWGraph == nil || len(request.EmbeddingIDs) != 0 {
			return nil, errors.New("index storage: HNSW build requires a graph and no Flat identities")
		}
		configuration := request.HNSWGraph.Configuration()
		request.Header.Version = indexhnsw.FormatVersion
		request.Header.EntryCount = request.HNSWGraph.Count()
		request.Header.Dimensions = configuration.Dimensions
		request.Header.Metric = configuration.Metric
		request.Header.MaximumConnections = configuration.MaximumConnections
		request.Header.MaximumBaseConnections = configuration.MaximumBaseConnections()
		request.Header.ConstructionEffort = configuration.ConstructionEffort
		request.Header.NavigationMode = configuration.NavigationMode
		request.Header.NavigationNormalization = request.HNSWGraph.NavigationNormalization()
		request.Header.NeighborSelectionMode = configuration.NeighborSelectionMode
		request.Header.CandidateExtension = configuration.CandidateExtension
		request.Header.SegmentOrdinal = 0
		request.Header.SegmentCount = 1
		request.Header.SegmentID = indexhnsw.StableSegmentID(request.Header.GenerationID, 0, 1)
		request.Header.EntryPoint = request.HNSWGraph.EntryPoint()
		request.Header.MaximumLevel = request.HNSWGraph.MaximumLevel()
	default:
		return nil, fmt.Errorf("index storage: unsupported build algorithm %q", request.Header.Algorithm)
	}
	if err := request.Header.Validate(); err != nil {
		return nil, err
	}
	if request.ProjectionID == "" || request.Scope.SpaceID == "" || request.Scope.DomainID == "" || request.ConfigurationEpoch == 0 || request.FencingEpoch == 0 {
		return nil, errors.New("index storage: projection publication evidence is incomplete")
	}
	projectionKey := strings.Join([]string{"vector-index", string(request.Header.IndexVersionID), string(request.Header.PartitionID)}, "/")
	expectedProjectionID, err := projection.IDFor(projection.KindVectorIndex, request.Scope, projectionKey)
	if err != nil || request.ProjectionID != expectedProjectionID {
		return nil, errors.New("index storage: projection identity does not match the generation")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	privateDir := filepath.Join(s.private, string(request.Header.GenerationID)+".building."+uuid.NewString())
	if err := os.Mkdir(privateDir, 0o700); err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.privateBuilds[privateDir] = struct{}{}
	s.mu.Unlock()
	ok := false
	defer func() {
		if !ok {
			s.mu.Lock()
			delete(s.privateBuilds, privateDir)
			s.mu.Unlock()
			_ = os.RemoveAll(privateDir)
		}
	}()
	manifest := Manifest{
		Version: manifestVersion, Header: request.Header, ProjectionID: request.ProjectionID, Scope: request.Scope,
		ConfigurationEpoch: request.ConfigurationEpoch, FencingEpoch: request.FencingEpoch, CreateTime: request.Header.CreateTime.UTC(),
	}
	switch request.Header.Algorithm {
	case indexmodel.AlgorithmFlat:
		metadata, writeErr := indexflat.WriteFile(ctx, filepath.Join(privateDir, flatFileName), request.Header.flat(), request.EmbeddingIDs)
		if writeErr != nil {
			return nil, writeErr
		}
		manifest.FileBytes, manifest.FileSHA256 = metadata.Bytes, metadata.SHA256
		manifest.HeaderSHA256, manifest.EntriesSHA256 = metadata.HeaderSHA256, metadata.EntriesSHA256
		manifest.MaterializerVersion = VectorMaterializerVersion
	case indexmodel.AlgorithmHNSW:
		metadata, writeErr := indexhnsw.WriteFile(ctx, filepath.Join(privateDir, hnswFileName), request.Header.hnsw(), request.HNSWGraph)
		if writeErr != nil {
			return nil, writeErr
		}
		manifest.FileBytes, manifest.FileSHA256 = metadata.Bytes, metadata.SHA256
		manifest.HeaderSHA256, manifest.IDsSHA256 = metadata.HeaderSHA256, metadata.IDsSHA256
		manifest.VectorsSHA256, manifest.GraphSHA256 = metadata.VectorsSHA256, metadata.GraphSHA256
		manifest.MaterializerVersion = VectorMaterializerVersion
	}
	manifest.ManifestDigest, err = manifestDigest(manifest)
	if err != nil {
		return nil, err
	}
	if err := writeJSONAtomic(privateDir, manifestName, manifest); err != nil {
		return nil, err
	}
	if err := syncDirectory(privateDir); err != nil {
		return nil, err
	}
	artifact := manifest.ArtifactManifest()
	if err := artifact.Validate(); err != nil {
		return nil, err
	}
	ok = true
	return &Publication{store: s, privateDir: privateDir, manifest: manifest, expectedActive: request.ExpectedActiveGenerationID, artifact: artifact}, nil
}

func (m Manifest) Generation(state indexmodel.GenerationState) (indexmodel.Generation, error) {
	generation := indexmodel.Generation{
		ID: m.Header.GenerationID, IndexVersionID: m.Header.IndexVersionID, PartitionID: m.Header.PartitionID,
		PartitionKey: m.Header.PartitionKey, NodeID: m.Header.NodeID, BuildEpoch: m.Header.BuildEpoch,
		Algorithm: m.Header.Algorithm, State: state, BuildRevision: m.Header.BuildRevision,
		AppliedRevision: m.Header.AppliedRevision, DurableRevision: m.Header.DurableRevision,
		EntryCount: m.Header.EntryCount, StorageBytes: m.FileBytes, ManifestDigest: m.ManifestDigest,
		SecurityPopulation: m.Header.SecurityPopulation, CreateTime: m.CreateTime, UpdateTime: m.CreateTime,
	}
	if err := generation.Validate(); err != nil {
		return indexmodel.Generation{}, err
	}
	return generation, nil
}

func (m Manifest) ArtifactManifest() projection.ArtifactManifest {
	materializerVersion := m.MaterializerVersion
	format := ""
	switch m.Header.Algorithm {
	case indexmodel.AlgorithmFlat:
		if materializerVersion == "" {
			materializerVersion = FlatMaterializerVersion
		}
		format = indexflat.FormatName
	case indexmodel.AlgorithmHNSW:
		if materializerVersion == "" {
			materializerVersion = HNSWMaterializerVersion
		}
		format = indexhnsw.FormatName
	}
	return projection.ArtifactManifest{
		ProjectionID: m.ProjectionID, Kind: projection.KindVectorIndex, Scope: m.Scope,
		ConfigurationHash: m.Header.ConfigurationFingerprint, ConfigurationEpoch: m.ConfigurationEpoch,
		MaterializerVersion: materializerVersion, Source: projection.Frontier{Revision: m.Header.DurableRevision},
		FencingEpoch: m.FencingEpoch, Generation: string(m.Header.GenerationID), Format: format,
		Checksum: m.ManifestDigest, Bytes: m.FileBytes,
	}
}

func (p *Publication) Manifest() projection.ArtifactManifest { return p.artifact }

func (p *Publication) Validate(ctx context.Context, expected projection.ArtifactManifest) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.aborted {
		return errors.New("index storage: publication was aborted")
	}
	if p.artifact != expected {
		return errors.New("index storage: artifact manifest mismatch")
	}
	_, err := validateGenerationDirectory(ctx, p.privateDir, &p.manifest)
	return err
}

func (p *Publication) Activate(ctx context.Context) (func(context.Context) error, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.aborted {
		return nil, errors.New("index storage: publication was aborted")
	}
	if p.activated {
		return nil, errors.New("index storage: publication is already active")
	}
	if _, err := validateGenerationDirectory(ctx, p.privateDir, &p.manifest); err != nil {
		return nil, err
	}
	s := p.store
	s.mu.Lock()
	defer s.mu.Unlock()
	key := generationKey(p.manifest.Header.IndexVersionID, p.manifest.Header.PartitionID)
	current, exists := s.mapping.Entries[key]
	fencedGeneration, wasFenced := s.mapping.Fenced[key]
	destination := filepath.Join(s.generations, string(p.manifest.Header.GenerationID))
	if exists && current.GenerationID == p.manifest.Header.GenerationID {
		existing, validateErr := validateGenerationDirectory(ctx, destination, &p.manifest)
		if validateErr != nil || existing.ManifestDigest != p.manifest.ManifestDigest {
			return nil, ErrPublicationConflict
		}
		if err := os.RemoveAll(p.privateDir); err != nil {
			return nil, err
		}
		delete(s.privateBuilds, p.privateDir)
		p.activated = true
		return func(context.Context) error { return nil }, nil
	}
	if (p.expectedActive == "") != !exists || (exists && current.GenerationID != p.expectedActive) {
		return nil, ErrPublicationConflict
	}
	if _, err := os.Stat(destination); err == nil {
		existing, validateErr := validateGenerationDirectory(ctx, destination, &p.manifest)
		if validateErr != nil || existing.ManifestDigest != p.manifest.ManifestDigest {
			return nil, ErrPublicationConflict
		}
		_ = os.RemoveAll(p.privateDir)
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	} else if err := os.Rename(p.privateDir, destination); err != nil {
		return nil, err
	}
	if err := syncDirectory(s.generations); err != nil {
		return nil, err
	}
	if exists {
		previous := current
		p.previous = &previous
	}
	if wasFenced {
		previousFenced := fencedGeneration
		p.previousFenced = &previousFenced
	}
	nextEpoch := uint64(1)
	if exists {
		nextEpoch = current.Epoch + 1
	}
	s.mapping.Entries[key] = mappingEntry{GenerationID: p.manifest.Header.GenerationID, Epoch: nextEpoch, State: indexmodel.GenerationStateReady}
	delete(s.mapping.Fenced, key)
	if err := s.writeMappingLocked(); err != nil {
		if exists {
			s.mapping.Entries[key] = current
		} else {
			delete(s.mapping.Entries, key)
		}
		if wasFenced {
			s.mapping.Fenced[key] = fencedGeneration
		}
		_ = s.writeMappingLocked()
		return nil, err
	}
	delete(s.privateBuilds, p.privateDir)
	p.activated = true
	rollback := func(rollbackCtx context.Context) error {
		if err := rollbackCtx.Err(); err != nil {
			return err
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		s.mu.Lock()
		defer s.mu.Unlock()
		active, ok := s.mapping.Entries[key]
		if !ok || active.GenerationID != p.manifest.Header.GenerationID {
			return ErrPublicationConflict
		}
		if p.previous == nil {
			delete(s.mapping.Entries, key)
		} else {
			s.mapping.Entries[key] = *p.previous
		}
		if p.previousFenced != nil {
			s.mapping.Fenced[key] = *p.previousFenced
		}
		return s.writeMappingLocked()
	}
	return rollback, nil
}

func (p *Publication) Abort(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.aborted {
		return nil
	}
	p.aborted = true
	p.store.mu.Lock()
	delete(p.store.privateBuilds, p.privateDir)
	p.store.mu.Unlock()
	if p.activated {
		return nil
	}
	return os.RemoveAll(p.privateDir)
}

func (s *Store) MarkGenerationState(ctx context.Context, versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID, generationID indexmodel.IndexGenerationID, state indexmodel.GenerationState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if state != indexmodel.GenerationStateReady && state != indexmodel.GenerationStateServing && state != indexmodel.GenerationStateSuperseded {
		return errors.New("index storage: active generation state is invalid")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := generationKey(versionID, partitionID)
	entry, ok := s.mapping.Entries[key]
	if !ok || entry.GenerationID != generationID {
		return ErrPublicationConflict
	}
	if entry.State == state {
		return nil
	}
	previous := entry
	entry.State = state
	s.mapping.Entries[key] = entry
	if err := s.writeMappingLocked(); err != nil {
		s.mapping.Entries[key] = previous
		return err
	}
	return nil
}

func (s *Store) ActiveGenerationID(versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID) (indexmodel.IndexGenerationID, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.mapping.Entries[generationKey(versionID, partitionID)]
	return entry.GenerationID, ok
}

func (s *Store) NextBuildEpoch(ctx context.Context, versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID, nodeID uint64) (uint64, error) {
	if nodeID == 0 {
		return 0, errors.New("index storage: node id is required")
	}
	manifests, err := s.Manifests(ctx)
	if err != nil {
		return 0, err
	}
	next := uint64(time.Now().UTC().UnixNano())
	if next == 0 {
		next = 1
	}
	for _, manifest := range manifests {
		header := manifest.Header
		if header.IndexVersionID == versionID && header.PartitionID == partitionID && header.NodeID == nodeID && header.BuildEpoch >= next {
			next = header.BuildEpoch + 1
		}
	}
	return next, nil
}

func (s *Store) FenceCorruptActive(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	entries := make(map[string]mappingEntry, len(s.mapping.Entries))
	for key, entry := range s.mapping.Entries {
		entries[key] = entry
	}
	s.mu.Unlock()
	for key, entry := range entries {
		if _, err := validateGenerationDirectory(ctx, filepath.Join(s.generations, string(entry.GenerationID)), nil); err == nil {
			continue
		}
		s.mu.Lock()
		current, ok := s.mapping.Entries[key]
		if ok && current.GenerationID == entry.GenerationID {
			quarantineErr := s.quarantinePath(filepath.Join(s.generations, string(entry.GenerationID)), "corrupt")
			delete(s.mapping.Entries, key)
			s.mapping.Fenced[key] = entry.GenerationID
			writeErr := s.writeMappingLocked()
			s.mu.Unlock()
			if writeErr != nil || quarantineErr != nil {
				return errors.Join(writeErr, quarantineErr)
			}
			continue
		}
		s.mu.Unlock()
	}
	return nil
}

func (s *Store) FenceActive(ctx context.Context, versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := generationKey(versionID, partitionID)
	entry, ok := s.mapping.Entries[key]
	if !ok {
		return nil
	}
	quarantineErr := s.quarantinePath(filepath.Join(s.generations, string(entry.GenerationID)), "corrupt")
	delete(s.mapping.Entries, key)
	s.mapping.Fenced[key] = entry.GenerationID
	return errors.Join(s.writeMappingLocked(), quarantineErr)
}

func (s *Store) Deactivate(ctx context.Context, versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID) (indexmodel.IndexGenerationID, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	key := generationKey(versionID, partitionID)
	entry, ok := s.mapping.Entries[key]
	if !ok {
		return "", nil
	}
	delete(s.mapping.Entries, key)
	if err := s.writeMappingLocked(); err != nil {
		s.mapping.Entries[key] = entry
		return "", err
	}
	return entry.GenerationID, nil
}

func (s *Store) ManifestsForVersion(ctx context.Context, versionID indexmodel.IndexVersionID) ([]Manifest, error) {
	manifests, err := s.Manifests(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]Manifest, 0)
	for _, manifest := range manifests {
		if manifest.Header.IndexVersionID == versionID {
			out = append(out, manifest)
		}
	}
	return out, nil
}

func (s *Store) OpenActive(ctx context.Context, versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID) (*Handle, error) {
	key := generationKey(versionID, partitionID)
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.mapping.Entries[key]
	_, fenced := s.mapping.Fenced[key]
	if !ok {
		if fenced {
			return nil, ErrCorruptArtifact
		}
		return nil, ErrGenerationNotFound
	}
	return s.openGenerationLocked(ctx, entry.GenerationID)
}

func (s *Store) OpenGeneration(ctx context.Context, generationID indexmodel.IndexGenerationID) (*Handle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.openGenerationLocked(ctx, generationID)
}

func (s *Store) openGenerationLocked(ctx context.Context, generationID indexmodel.IndexGenerationID) (*Handle, error) {
	if _, err := uuid.Parse(string(generationID)); err != nil {
		return nil, ErrGenerationNotFound
	}
	directory := filepath.Join(s.generations, string(generationID))
	manifest, err := validateGenerationDirectory(ctx, directory, nil)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrGenerationNotFound
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: generation %s: %v", ErrCorruptArtifact, generationID, err)
	}
	handle := &Handle{store: s, manifest: manifest}
	switch manifest.Header.Algorithm {
	case indexmodel.AlgorithmFlat:
		reader, _, openErr := indexflat.Open(ctx, filepath.Join(directory, flatFileName))
		if openErr != nil {
			return nil, fmt.Errorf("%w: flat generation %s: %v", ErrCorruptArtifact, generationID, openErr)
		}
		handle.flatReader = reader
	case indexmodel.AlgorithmHNSW:
		reader, _, openErr := indexhnsw.Open(ctx, filepath.Join(directory, hnswFileName))
		if openErr != nil {
			return nil, fmt.Errorf("%w: HNSW generation %s: %v", ErrCorruptArtifact, generationID, openErr)
		}
		handle.hnswReader = reader
	default:
		return nil, ErrCorruptArtifact
	}
	s.pins[generationID]++
	return handle, nil
}

func (h *Handle) Manifest() Manifest            { return h.manifest }
func (h *Handle) Reader() *indexflat.Reader     { return h.flatReader }
func (h *Handle) HNSWReader() *indexhnsw.Reader { return h.hnswReader }

func (h *Handle) Iterate(ctx context.Context, visit func(string) error) error {
	if h == nil {
		return errors.New("index storage: handle is nil")
	}
	if h.flatReader != nil {
		return h.flatReader.Iterate(ctx, visit)
	}
	if h.hnswReader != nil {
		return h.hnswReader.Iterate(ctx, visit)
	}
	return errors.New("index storage: generation reader is unavailable")
}

func (h *Handle) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	var err error
	if h.flatReader != nil {
		err = h.flatReader.Close()
	}
	if h.hnswReader != nil {
		err = errors.Join(err, h.hnswReader.Close())
	}
	h.store.releasePin(h.manifest.Header.GenerationID)
	return err
}

func (s *Store) Retire(ctx context.Context, generationID indexmodel.IndexGenerationID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, active := range s.mapping.Entries {
		if active.GenerationID == generationID {
			return ErrPublicationConflict
		}
	}
	if s.pins[generationID] != 0 {
		s.pendingDelete[generationID] = true
		return ErrPinned
	}
	return os.RemoveAll(filepath.Join(s.generations, string(generationID)))
}

func (s *Store) ActiveManifests(ctx context.Context) ([]Manifest, error) {
	s.mu.Lock()
	ids := make([]indexmodel.IndexGenerationID, 0, len(s.mapping.Entries))
	for _, entry := range s.mapping.Entries {
		ids = append(ids, entry.GenerationID)
	}
	s.mu.Unlock()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]Manifest, 0, len(ids))
	for _, generationID := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		manifest, err := validateGenerationDirectory(ctx, filepath.Join(s.generations, string(generationID)), nil)
		if err != nil {
			return nil, fmt.Errorf("%w: active generation %s: %v", ErrCorruptArtifact, generationID, err)
		}
		out = append(out, manifest)
	}
	return out, nil
}

func (s *Store) Generations(ctx context.Context) ([]indexmodel.Generation, error) {
	manifests, err := s.Manifests(ctx)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	active := make(map[indexmodel.IndexGenerationID]indexmodel.GenerationState, len(s.mapping.Entries))
	for _, entry := range s.mapping.Entries {
		state := entry.State
		if state == "" {
			state = indexmodel.GenerationStateServing
		}
		active[entry.GenerationID] = state
	}
	s.mu.Unlock()
	out := make([]indexmodel.Generation, 0, len(manifests))
	for _, manifest := range manifests {
		state := indexmodel.GenerationStateSuperseded
		if activeState, ok := active[manifest.Header.GenerationID]; ok {
			state = activeState
		}
		generation, err := manifest.Generation(state)
		if err != nil {
			return nil, err
		}
		out = append(out, generation)
	}
	return out, nil
}

func (s *Store) Manifests(ctx context.Context) ([]Manifest, error) {
	entries, err := os.ReadDir(s.generations)
	if err != nil {
		return nil, err
	}
	out := make([]Manifest, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !entry.IsDir() {
			continue
		}
		manifest, err := validateGenerationDirectory(ctx, filepath.Join(s.generations, entry.Name()), nil)
		if err != nil {
			return nil, err
		}
		out = append(out, manifest)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Header.GenerationID < out[j].Header.GenerationID })
	return out, nil
}

func (s *Store) CleanupOrphans(ctx context.Context) error {
	entries, err := os.ReadDir(s.generations)
	if err != nil {
		return err
	}
	s.mu.Lock()
	active := map[indexmodel.IndexGenerationID]struct{}{}
	for _, entry := range s.mapping.Entries {
		active[entry.GenerationID] = struct{}{}
	}
	s.mu.Unlock()
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := indexmodel.IndexGenerationID(entry.Name())
		if _, ok := active[id]; ok {
			continue
		}
		s.mu.Lock()
		pinned := s.pins[id] != 0
		if !pinned {
			err = os.RemoveAll(filepath.Join(s.generations, entry.Name()))
		}
		s.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return syncDirectory(s.generations)
}

func (s *Store) recover(ctx context.Context) error {
	privateEntries, err := os.ReadDir(s.private)
	if err != nil {
		return err
	}
	for _, entry := range privateEntries {
		if err := s.quarantinePath(filepath.Join(s.private, entry.Name()), "incomplete"); err != nil {
			return err
		}
	}
	entries, err := os.ReadDir(s.generations)
	if err != nil {
		return err
	}
	valid := map[indexmodel.IndexGenerationID]struct{}{}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		path := filepath.Join(s.generations, entry.Name())
		if !entry.IsDir() {
			if err := s.quarantinePath(path, "unknown"); err != nil {
				return err
			}
			continue
		}
		manifest, err := validateGenerationDirectory(ctx, path, nil)
		if err != nil || string(manifest.Header.GenerationID) != entry.Name() {
			if quarantineErr := s.quarantinePath(path, "corrupt"); quarantineErr != nil {
				return quarantineErr
			}
			continue
		}
		valid[manifest.Header.GenerationID] = struct{}{}
	}
	mappingChanged := false
	for key, active := range s.mapping.Entries {
		if _, ok := valid[active.GenerationID]; !ok {
			s.mapping.Fenced[key] = active.GenerationID
			delete(s.mapping.Entries, key)
			mappingChanged = true
		}
	}
	if mappingChanged {
		return s.writeMappingLocked()
	}
	return nil
}

func (s *Store) loadMapping() (mappingDocument, error) {
	path := filepath.Join(s.root, mappingName)
	payload, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		doc := mappingDocument{Version: mappingVersion, Entries: map[string]mappingEntry{}, Fenced: map[string]indexmodel.IndexGenerationID{}}
		doc.Checksum, _ = mappingChecksum(doc)
		return doc, nil
	}
	if err != nil {
		return mappingDocument{}, err
	}
	var doc mappingDocument
	if err := decodeStrictJSON(payload, &doc); err != nil {
		return mappingDocument{}, fmt.Errorf("%w: decode active mapping: %v", ErrCorruptArtifact, err)
	}
	if doc.Version != mappingVersion || doc.Entries == nil {
		return mappingDocument{}, fmt.Errorf("%w: unsupported active mapping", ErrCorruptArtifact)
	}
	want := doc.Checksum
	got, err := mappingChecksum(doc)
	if err != nil || want == "" || want != got {
		return mappingDocument{}, fmt.Errorf("%w: active mapping checksum", ErrCorruptArtifact)
	}
	if doc.Fenced == nil {
		doc.Fenced = map[string]indexmodel.IndexGenerationID{}
	}
	for key, entry := range doc.Entries {
		if strings.TrimSpace(key) == "" || entry.Epoch == 0 {
			return mappingDocument{}, fmt.Errorf("%w: active mapping entry", ErrCorruptArtifact)
		}
		if _, err := uuid.Parse(string(entry.GenerationID)); err != nil {
			return mappingDocument{}, fmt.Errorf("%w: active generation identity", ErrCorruptArtifact)
		}
		if entry.State != "" && entry.State != indexmodel.GenerationStateReady && entry.State != indexmodel.GenerationStateServing && entry.State != indexmodel.GenerationStateSuperseded {
			return mappingDocument{}, fmt.Errorf("%w: active generation state", ErrCorruptArtifact)
		}
		if entry.State == "" {
			entry.State = indexmodel.GenerationStateServing
			doc.Entries[key] = entry
		}
		if _, fenced := doc.Fenced[key]; fenced {
			return mappingDocument{}, fmt.Errorf("%w: mapping is both active and fenced", ErrCorruptArtifact)
		}
	}
	for key, generationID := range doc.Fenced {
		if strings.TrimSpace(key) == "" {
			return mappingDocument{}, fmt.Errorf("%w: fenced mapping entry", ErrCorruptArtifact)
		}
		if _, err := uuid.Parse(string(generationID)); err != nil {
			return mappingDocument{}, fmt.Errorf("%w: fenced generation identity", ErrCorruptArtifact)
		}
	}
	return doc, nil
}

func (s *Store) writeMappingLocked() error {
	s.mapping.Version = mappingVersion
	checksum, err := mappingChecksum(s.mapping)
	if err != nil {
		return err
	}
	s.mapping.Checksum = checksum
	return writeJSONAtomic(s.root, mappingName, s.mapping)
}

func (s *Store) releasePin(generationID indexmodel.IndexGenerationID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pins[generationID] <= 1 {
		delete(s.pins, generationID)
		if s.pendingDelete[generationID] {
			delete(s.pendingDelete, generationID)
			_ = os.RemoveAll(filepath.Join(s.generations, string(generationID)))
		}
	} else {
		s.pins[generationID]--
	}
}

func (s *Store) quarantinePath(path, reason string) error {
	base := filepath.Base(path)
	destination := filepath.Join(s.quarantine, fmt.Sprintf("%s.%s.%d", base, reason, time.Now().UTC().UnixNano()))
	if err := os.Rename(path, destination); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDirectory(s.quarantine)
}

func validateGenerationDirectory(ctx context.Context, directory string, expected *Manifest) (Manifest, error) {
	payload, err := os.ReadFile(filepath.Join(directory, manifestName))
	if err != nil {
		return Manifest{}, err
	}
	var manifest Manifest
	if err := decodeStrictJSON(payload, &manifest); err != nil {
		return Manifest{}, fmt.Errorf("%w: decode manifest: %v", ErrCorruptArtifact, err)
	}
	if manifest.Version != manifestVersion || manifest.CreateTime.IsZero() || manifest.ConfigurationEpoch == 0 || manifest.FencingEpoch == 0 {
		return Manifest{}, fmt.Errorf("%w: unsupported manifest", ErrCorruptArtifact)
	}
	if err := manifest.ArtifactManifest().Validate(); err != nil {
		return Manifest{}, fmt.Errorf("%w: artifact manifest: %v", ErrCorruptArtifact, err)
	}
	wantDigest := manifest.ManifestDigest
	gotDigest, err := manifestDigest(manifest)
	if err != nil || wantDigest == "" || wantDigest != gotDigest {
		return Manifest{}, fmt.Errorf("%w: manifest digest", ErrCorruptArtifact)
	}
	if expected != nil && expected.ManifestDigest != manifest.ManifestDigest {
		return Manifest{}, fmt.Errorf("%w: unexpected manifest", ErrCorruptArtifact)
	}
	switch manifest.Header.Algorithm {
	case indexmodel.AlgorithmFlat:
		if manifest.MaterializerVersion != "" && manifest.MaterializerVersion != FlatMaterializerVersion && manifest.MaterializerVersion != VectorMaterializerVersion || manifest.IDsSHA256 != "" || manifest.VectorsSHA256 != "" || manifest.GraphSHA256 != "" {
			return Manifest{}, fmt.Errorf("%w: Flat manifest metadata", ErrCorruptArtifact)
		}
		reader, metadata, openErr := indexflat.Open(ctx, filepath.Join(directory, flatFileName))
		if openErr != nil {
			return Manifest{}, fmt.Errorf("%w: %v", ErrCorruptArtifact, openErr)
		}
		header := generationHeaderFromFlat(reader.Header())
		_ = reader.Close()
		if header != manifest.Header || metadata.Bytes != manifest.FileBytes || metadata.SHA256 != manifest.FileSHA256 || metadata.HeaderSHA256 != manifest.HeaderSHA256 || metadata.EntriesSHA256 != manifest.EntriesSHA256 {
			return Manifest{}, fmt.Errorf("%w: Flat manifest/file mismatch", ErrCorruptArtifact)
		}
	case indexmodel.AlgorithmHNSW:
		if manifest.MaterializerVersion != VectorMaterializerVersion || manifest.EntriesSHA256 != "" {
			return Manifest{}, fmt.Errorf("%w: HNSW manifest metadata", ErrCorruptArtifact)
		}
		reader, metadata, openErr := indexhnsw.Open(ctx, filepath.Join(directory, hnswFileName))
		if openErr != nil {
			return Manifest{}, fmt.Errorf("%w: %v", ErrCorruptArtifact, openErr)
		}
		header := generationHeaderFromHNSW(reader.Header())
		_ = reader.Close()
		if header != manifest.Header || metadata.Bytes != manifest.FileBytes || metadata.SHA256 != manifest.FileSHA256 || metadata.HeaderSHA256 != manifest.HeaderSHA256 || metadata.IDsSHA256 != manifest.IDsSHA256 || metadata.VectorsSHA256 != manifest.VectorsSHA256 || metadata.GraphSHA256 != manifest.GraphSHA256 {
			return Manifest{}, fmt.Errorf("%w: HNSW manifest/file mismatch", ErrCorruptArtifact)
		}
	default:
		return Manifest{}, fmt.Errorf("%w: unsupported generation algorithm", ErrCorruptArtifact)
	}
	return manifest, nil
}

func decodeStrictJSON(payload []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("trailing JSON value")
		}
		return err
	}
	return nil
}

func manifestDigest(manifest Manifest) (string, error) {
	manifest.ManifestDigest = ""
	payload, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func mappingChecksum(doc mappingDocument) (string, error) {
	doc.Checksum = ""
	payload, err := json.Marshal(doc)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func generationKey(versionID indexmodel.IndexVersionID, partitionID indexmodel.IndexPartitionID) string {
	return string(versionID) + "\x00" + string(partitionID)
}

func writeJSONAtomic(directory, name string, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	temporary := filepath.Join(directory, name+".tmp."+uuid.NewString())
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		_ = file.Close()
		if !ok {
			_ = os.Remove(temporary)
		}
	}()
	if _, err := file.Write(payload); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(temporary, filepath.Join(directory, name)); err != nil {
		return err
	}
	if err := syncDirectory(directory); err != nil {
		return err
	}
	ok = true
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
