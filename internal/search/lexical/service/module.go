package service

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/projection"
	"github.com/myceldb/mycel/internal/runtime"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	"github.com/myceldb/mycel/internal/search/lexical/index"
)

const ModuleName = "lexical_search"

type Manager interface {
	Search(ctx context.Context, spaceID string, domainID string, query string, opts index.SearchOptions) (index.SearchResponse, error)
	Status(ctx context.Context, spaceID string, domainID string, latestKnownGraphRevision uint64) Status
	Rebuild(ctx context.Context, spaceID string, domainID string, docs []index.IndexedDocument, latestRevision uint64) error
	OnGraphCommitted(ctx context.Context, event graphchange.CommittedEvent) error
}

type Module struct {
	mu                   sync.Mutex
	root                 string
	services             map[string]*Service
	started              bool
	legacyWritesEnabled  bool
	cutover              *lexicalcutover.Controller
	replicatedCutover    *ReplicatedCutoverAuthority
	startedAt            time.Time
	lastErr              error
	encryption           *encryption.Service
	gate                 *quiesce.Gate
	projectionRegistries *projection.RegistryManager
	raftGroups           *consensus.MultiGroup
	raftPartitionCount   uint32
	raftLocalNode        consensus.NodeID
}

func NewModule() *Module {
	return &Module{services: map[string]*Service{}, gate: quiesce.NewGate(ModuleName), legacyWritesEnabled: true}
}

func (m *Module) ConfigureReplicatedCutover(localNode consensus.NodeID, nodeCount uint64) error {
	if m == nil {
		return lexicalcutover.ErrInvalid
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cutover != nil || m.replicatedCutover != nil {
		return lexicalcutover.ErrPrecondition
	}
	authority, err := NewReplicatedCutoverAuthority(localNode, nodeCount, m)
	if err != nil {
		return err
	}
	m.replicatedCutover = authority
	return nil
}

func (m *Module) ReplicatedCutoverAuthority() *ReplicatedCutoverAuthority {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.replicatedCutover
}

func (m *Module) CutoverRaftStateMachine() consensus.StateMachine {
	return m.ReplicatedCutoverAuthority()
}

func (m *Module) Name() string { return ModuleName }

func (m *Module) WithProjectionRegistryManager(manager *projection.RegistryManager) *Module {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.projectionRegistries = manager
	return m
}

// EnableExperimentalRaft supplies the source-partition ownership and common
// projection registry used by clustered lexical materialization. The lexical
// artifact remains node-local; only lifecycle metadata is replicated.
func (m *Module) EnableExperimentalRaft(groups *consensus.MultiGroup, localNode consensus.NodeID, partitionCount uint32) {
	m.mu.Lock()
	m.raftGroups = groups
	m.raftLocalNode = localNode
	m.raftPartitionCount = partitionCount
	replicatedCutover := m.replicatedCutover
	m.mu.Unlock()
	if replicatedCutover != nil {
		replicatedCutover.AttachGroups(groups)
	}
}

func (m *Module) Init(_ context.Context, host runtime.Host) runtime.InitResult {
	m.mu.Lock()
	m.root = host.DataDir()
	if m.gate == nil {
		m.gate = quiesce.NewGate(ModuleName)
	}
	if registrar, ok := host.(runtime.QuiesceRegistrar); ok {
		if err := registrar.RegisterQuiesceParticipant(m.gate); err != nil {
			m.mu.Unlock()
			return runtime.Abort(ModuleName, "quiesce", "register lexical search quiesce participant", err)
		}
	}
	if provider, ok := host.(runtime.EncryptionProvider); ok {
		m.encryption = provider.EncryptionService()
	}
	if m.services == nil {
		m.services = map[string]*Service{}
	}
	m.mu.Unlock()
	m.mu.Lock()
	replicatedCutover := m.replicatedCutover
	m.mu.Unlock()
	var store lexicalcutover.StateStore
	if replicatedCutover != nil {
		store = replicatedCutover
	} else {
		fileStore, err := lexicalcutover.NewFileStore(filepath.Join(host.DataDir(), "control", "lexical-cutover.json"))
		if err != nil {
			return runtime.Abort(ModuleName, "cutover-storage", "configure lexical cutover storage", err)
		}
		store = fileStore
	}
	controller, err := lexicalcutover.NewPersistent(store, m)
	if err != nil {
		return runtime.Abort(ModuleName, "cutover-recovery", "recover lexical cutover authority", err)
	}
	m.mu.Lock()
	m.cutover = controller
	m.mu.Unlock()
	return runtime.OK(ModuleName)
}

func (m *Module) Start(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.started = true
	m.startedAt = time.Now().UTC()
	return nil
}

func (m *Module) Stop(context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.started = false
	return nil
}

func (m *Module) StatusReport(context.Context) runtime.ServiceStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	status := runtime.ServiceStatus{Name: ModuleName, State: "ready", Started: m.started, StartedAt: m.startedAt}
	if m.lastErr != nil {
		status.State = "degraded"
		status.LastError = m.lastErr.Error()
	}
	return status
}

func (m *Module) Status(ctx context.Context, spaceID string, domainID string, latestKnownGraphRevision uint64) Status {
	status := m.LocalStatus(spaceID, domainID, latestKnownGraphRevision)
	if err := m.validateCommonLexicalProjection(ctx, spaceID, domainID, status, true); err != nil {
		status.State = StateUnavailable
		status.LastError = err.Error()
	}
	return status
}

// LocalStatus validates only the replica-local legacy artifact. Distributed
// rollback uses it before the all-member barrier because followers must prove
// local catch-up without claiming common projection ownership.
func (m *Module) LocalStatus(spaceID, domainID string, latestKnownGraphRevision uint64) Status {
	return m.serviceFor(spaceID, domainID).Status(latestKnownGraphRevision)
}

func (m *Module) SetLegacyWritesEnabled(enabled bool) error {
	if m == nil {
		return errors.New("lexical search module is not configured")
	}
	m.mu.Lock()
	m.legacyWritesEnabled = enabled
	m.mu.Unlock()
	return nil
}

func (m *Module) CutoverController() *lexicalcutover.Controller {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cutover
}

func (m *Module) LegacyWritesEnabled() bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.legacyWritesEnabled
}

func (m *Module) Search(ctx context.Context, spaceID string, domainID string, query string, opts index.SearchOptions) (index.SearchResponse, error) {
	if err := m.validateCommonLexicalProjection(ctx, spaceID, domainID, m.serviceFor(spaceID, domainID).Status(0), opts.AllowStale); err != nil {
		return index.SearchResponse{}, fmt.Errorf("%w: %v", ErrIndexUnavailable, err)
	}
	return m.serviceFor(spaceID, domainID).Search(query, opts)
}

func (m *Module) RefreshCommonProjection(ctx context.Context, spaceID string, domainID string, latestRevision uint64) error {
	return m.publishCommonLexicalProjection(ctx, spaceID, domainID, latestRevision)
}

// MarkRebuildRequired fences the replicated lexical readiness state after an
// authoritative journal gap. A complete rebuild clears the local marker.
func (m *Module) MarkRebuildRequired(ctx context.Context, spaceID string, domainID string, reason string, latestRevision uint64) error {
	release, err := m.enterMutation(ctx)
	if err != nil {
		return err
	}
	defer release()
	m.mu.Lock()
	writesEnabled := m.legacyWritesEnabled
	m.mu.Unlock()
	if !writesEnabled {
		return nil
	}
	m.serviceFor(spaceID, domainID).MarkRebuildRequired(reason)
	return m.publishCommonLexicalProjection(ctx, spaceID, domainID, latestRevision)
}

func (m *Module) Rebuild(ctx context.Context, spaceID string, domainID string, docs []index.IndexedDocument, latestRevision uint64) error {
	return m.rebuild(ctx, spaceID, domainID, docs, latestRevision, true)
}

// RebuildWithoutPublication materializes a local lexical artifact without
// advancing replicated projection metadata. Historical replay uses this until
// the complete local artifact and cursor have been materialized.
func (m *Module) RebuildWithoutPublication(ctx context.Context, spaceID string, domainID string, docs []index.IndexedDocument, latestRevision uint64) error {
	return m.rebuild(ctx, spaceID, domainID, docs, latestRevision, false)
}

func (m *Module) rebuild(ctx context.Context, spaceID string, domainID string, docs []index.IndexedDocument, latestRevision uint64, publish bool) error {
	release, err := m.enterMutation(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := m.serviceFor(spaceID, domainID).Rebuild(docs, latestRevision); err != nil {
		return err
	}
	if !publish {
		return nil
	}
	return m.publishCommonLexicalProjection(ctx, spaceID, domainID, latestRevision)
}

// RebuildFromSnapshot serializes snapshot capture and publication with graph
// change application for the same lexical scope. Events that arrive while the
// snapshot is being collected apply after the snapshot is published.
func (m *Module) RebuildFromSnapshot(ctx context.Context, spaceID string, domainID string, snapshot RebuildSnapshot) error {
	return m.rebuildFromSnapshot(ctx, spaceID, domainID, snapshot, true)
}

// RebuildFromSnapshotWithoutPublication catches a replica-local legacy
// artifact up without claiming common projection ownership. Distributed
// rollback uses this on every member before the all-member authority barrier.
func (m *Module) RebuildFromSnapshotWithoutPublication(ctx context.Context, spaceID string, domainID string, snapshot RebuildSnapshot) error {
	return m.rebuildFromSnapshot(ctx, spaceID, domainID, snapshot, false)
}

func (m *Module) rebuildFromSnapshot(ctx context.Context, spaceID string, domainID string, snapshot RebuildSnapshot, publish bool) error {
	release, err := m.enterMutation(ctx)
	if err != nil {
		return err
	}
	defer release()
	var latestRevision uint64
	wrapped := func() ([]index.IndexedDocument, uint64, error) {
		docs, revision, err := snapshot()
		latestRevision = revision
		return docs, revision, err
	}
	if err := m.serviceFor(spaceID, domainID).RebuildFromSnapshot(wrapped); err != nil {
		return err
	}
	if !publish {
		return nil
	}
	return m.publishCommonLexicalProjection(ctx, spaceID, domainID, latestRevision)
}

func (m *Module) OnGraphCommitted(ctx context.Context, event graphchange.CommittedEvent) error {
	return m.applyGraphCommitted(ctx, event, true)
}

// ApplyGraphCommittedWithoutPublication applies one graph change to the local
// lexical artifact without publishing a common projection frontier. Replay
// callers publish once after the complete history has been materialized.
func (m *Module) ApplyGraphCommittedWithoutPublication(ctx context.Context, event graphchange.CommittedEvent) error {
	return m.applyGraphCommitted(ctx, event, false)
}

func (m *Module) applyGraphCommitted(ctx context.Context, event graphchange.CommittedEvent, publish bool) error {
	release, err := m.enterMutation(ctx)
	if err != nil {
		return err
	}
	defer release()
	m.mu.Lock()
	writesEnabled := m.legacyWritesEnabled
	m.mu.Unlock()
	if !writesEnabled {
		return nil
	}
	event.Normalize()
	if event.SpaceID.String() == "" || event.DomainID.String() == "" {
		return nil
	}
	byDomain := map[string][]index.IndexedDocument{}
	for _, domainID := range event.DomainIDs {
		if domainID != uuid.Nil {
			byDomain[domainID.String()] = nil
		}
	}
	if event.DomainID != uuid.Nil {
		byDomain[event.DomainID.String()] = nil
	}
	for _, change := range event.Changes {
		change.Type = graphchange.NormalizeChangeType(string(change.Type))
		switch change.Type {
		case graphchange.ChangeTypeNodeCreated, graphchange.ChangeTypeNodeUpdated:
			if change.Node == nil {
				continue
			}
			domainID := change.Node.DomainID.String()
			byDomain[domainID] = append(byDomain[domainID], index.IndexedDocument{Document: analyzer.ExtractNodeDocument(*change.Node), GraphRevision: event.GraphRevision})
		case graphchange.ChangeTypeNodeDeleted:
			nodeID := firstNodeID(change)
			if nodeID == "" {
				continue
			}
			domainID := deletedNodeDomain(event, change)
			if domainID == "" {
				domainID = event.DomainID.String()
			}
			byDomain[domainID] = append(byDomain[domainID], index.IndexedDocument{Document: analyzer.Document{NodeID: nodeID}, GraphRevision: event.GraphRevision, Deleted: true})
		}
	}
	for domainID, docs := range byDomain {
		if err := m.serviceFor(event.SpaceID.String(), domainID).ApplyDocuments(docs, event.GraphRevision); err != nil {
			m.recordError(err)
			return err
		}
		if publish {
			if err := m.publishCommonLexicalProjection(ctx, event.SpaceID.String(), domainID, event.GraphRevision); err != nil {
				m.recordError(err)
				return err
			}
		}
	}
	return nil
}

func (m *Module) enterMutation(ctx context.Context) (func(), error) {
	if m.gate == nil {
		return func() {}, nil
	}
	release, err := m.gate.Enter(ctx)
	if err != nil {
		return nil, quiesce.GRPCError(err)
	}
	return release, nil
}

func (m *Module) serviceFor(spaceID string, domainID string) *Service {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.services == nil {
		m.services = map[string]*Service{}
	}
	key := scopeKey(spaceID, domainID)
	if svc := m.services[key]; svc != nil {
		return svc
	}
	svc := NewWithEncryption(m.root, spaceID, domainID, m.encryption)
	m.services[key] = svc
	return svc
}

func (m *Module) recordError(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastErr = err
}

func scopeKey(spaceID, domainID string) string { return spaceID + "/" + domainID }

func firstNodeID(change graphchange.Change) string {
	if change.NodeID != "" {
		return change.NodeID
	}
	if change.OldNode != nil && change.OldNode.ID != uuid.Nil {
		return change.OldNode.ID.String()
	}
	if change.Node != nil && change.Node.ID != uuid.Nil {
		return change.Node.ID.String()
	}
	return ""
}

func deletedNodeDomain(event graphchange.CommittedEvent, change graphchange.Change) string {
	if change.OldNode != nil && change.OldNode.DomainID != uuid.Nil {
		return change.OldNode.DomainID.String()
	}
	if change.Node != nil && change.Node.DomainID != uuid.Nil {
		return change.Node.DomainID.String()
	}
	if change.NodeID != "" {
		if parsed, err := parseUUID(change.NodeID); err == nil {
			if domainID := event.OldDomainByNodeID[graph.NodeID(parsed)]; domainID != uuid.Nil {
				return domainID.String()
			}
		}
	}
	return ""
}

func parseUUID(raw string) (uuid.UUID, error) {
	return uuid.Parse(raw)
}
