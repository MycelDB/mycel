package service

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/graph/model"
	identity "github.com/myceldb/mycel/internal/identity/model"
	"github.com/myceldb/mycel/internal/projection"
	runtime "github.com/myceldb/mycel/internal/runtime"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	semanticbackfill "github.com/myceldb/mycel/internal/semantic/backfill"
	"github.com/myceldb/mycel/internal/semantic/connectors"
	semanticdiagnostics "github.com/myceldb/mycel/internal/semantic/diagnostics"
	semanticmaintenance "github.com/myceldb/mycel/internal/semantic/maintenance"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	semanticsearch "github.com/myceldb/mycel/internal/semantic/search"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	"github.com/myceldb/mycel/internal/semantic/vectorstore"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	storedomains "github.com/myceldb/mycel/internal/space/storage/domains"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ runtime.Starter = (*Module)(nil)
var _ runtime.Stopper = (*Module)(nil)
var _ runtime.StatusReporter = (*Module)(nil)

type semanticGateContextKey struct{}
type semanticRebuildContextKey struct{}

type ObservabilityObserver interface {
	SetManagedGenerationWork(state string, count uint64)
	ObserveManagedGenerationRetry(reason string)
}

type Module struct {
	mu                               sync.Mutex
	raftAppliedCommandsMu            sync.Mutex
	globalMutationMu                 sync.Mutex
	authorizationRevisionMu          sync.Mutex
	credentialProjectionRepairNeeded bool
	publicationFencesMu              sync.Mutex
	publicationFences                map[string]*semanticPublicationFence
	projectionLeasesMu               sync.Mutex
	dataDir                          string
	encryption                       *encryption.Service
	global                           storesemantic.GlobalManager
	globalBase                       storesemantic.GlobalManager
	spaces                           map[domainspace.SpaceID]storesemantic.SpaceManager
	maintenanceManagers              map[domainspace.SpaceID]storesemantic.MaintenanceManager
	maintenanceConfig                MaintenanceConfig
	schemas                          SchemaReader
	graphs                           GraphReader
	graphRevisions                   GraphRevisionReader
	inferenceInvoker                 connectors.InferenceInvoker
	inferenceProjection              InferenceProjection
	authorizationRevisionSink        AuthorizationRevisionSink
	logger                           *slog.Logger
	maintenanceCancel                context.CancelFunc
	dirtyWorkLifetimeOnce            sync.Once
	dirtyWorkLifetime                context.Context
	cancelDirtyWork                  context.CancelFunc
	budgetTransitionCancel           context.CancelFunc
	maintenanceWG                    sync.WaitGroup
	maintenanceRunning               bool
	maintenanceStarted               time.Time
	stats                            MaintenanceStats
	gate                             *quiesce.Gate
	wal                              *wal.Manager
	walProgress                      wal.AppliedLSNStore
	walWaiter                        *wal.ApplyWaiter
	semanticWALFailure               *semanticWALApplyFailure
	writeAllowed                     func() error
	raftGroups                       *consensus.MultiGroup
	raftPartitionCount               uint32
	raftLocalNode                    consensus.NodeID
	raftNodeAddrs                    []string
	raftBackendClient                backend.Client
	projectionRegistries             *projection.RegistryManager
	usageSpaceCatalog                UsageSpaceCatalog
	conditionalRuleSupportProbe      func(context.Context, consensus.NodeID, domainspace.SpaceID) error
	semanticLeadershipProbe          func(domainspace.SpaceID) (consensus.NodeID, uint64, bool, error)
	raftAppliedCommands              map[string]struct{}
	raftAppliedCommandsPersistHook   func(stage string)
	observabilityMu                  sync.Mutex
	observer                         ObservabilityObserver
	generationWorkBySpace            map[domainspace.SpaceID]map[string]uint64
}

type MaintenanceStats struct {
	AnalyzerRuns        int
	WorkerRuns          int
	LastAnalyzerError   string
	LastWorkerError     string
	LastAnalyzerAt      time.Time
	LastWorkerAt        time.Time
	LastWorkerSuccessAt time.Time
	LastWorkerErrorAt   time.Time
}

func NewModule(config ...Config) *Module {
	cfg := Config{}
	if len(config) > 0 {
		cfg = config[0]
	}

	return &Module{spaces: map[domainspace.SpaceID]storesemantic.SpaceManager{}, maintenanceManagers: map[domainspace.SpaceID]storesemantic.MaintenanceManager{}, gate: quiesce.NewGate(ModuleName), maintenanceConfig: cfg.MaintenanceConfig, schemas: cfg.SchemaReader, graphs: cfg.GraphReader, graphRevisions: cfg.GraphRevisionReader, inferenceInvoker: cfg.InferenceInvoker, inferenceProjection: cfg.InferenceProjection, generationWorkBySpace: map[domainspace.SpaceID]map[string]uint64{}}
}

func (m *Module) Name() string { return ModuleName }

func (m *Module) SetObservabilityObserver(observer ObservabilityObserver) {
	if m == nil {
		return
	}
	m.observabilityMu.Lock()
	m.observer = observer
	m.observabilityMu.Unlock()
}

func (m *Module) ObserveManagedGenerationRetry(reason string) {
	m.observabilityMu.Lock()
	observer := m.observer
	m.observabilityMu.Unlock()
	if observer != nil {
		observer.ObserveManagedGenerationRetry(reason)
	}
}

func (m *Module) WithAuthorizationRevisionSink(sink AuthorizationRevisionSink) *Module {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.authorizationRevisionSink = sink
	return m
}

func (m *Module) Init(ctx context.Context, host runtime.Host) runtime.InitResult {
	global := storesemantic.NewGlobalManager()
	if err := global.Init(ctx, filepath.Join(host.DataDir(), "meta")); err != nil {
		return runtime.Abort(ModuleName, "store", "failed to open semantic global store", err)
	}
	if _, err := global.EnsureDefaultVectorStore(ctx); err != nil {
		var conflict *storesemantic.VectorStoreConflictError
		if !errors.As(err, &conflict) {
			return runtime.Abort(ModuleName, "store", "failed to ensure default vector store", err)
		}
		// Legacy ambiguous catalogs remain readable for UUID-directed remediation.
		// All name/key lookup and colliding mutation paths continue to fail closed.
	}
	m.dataDir = host.DataDir()
	if provider, ok := host.(runtime.EncryptionProvider); ok {
		m.encryption = provider.EncryptionService()
	}
	if m.raftAppliedCommands == nil {
		m.raftAppliedCommands = map[string]struct{}{}
	}
	if err := m.loadRaftAppliedCommands(); err != nil {
		return runtime.Abort(ModuleName, "raft", "failed to load semantic applied-command markers", err)
	}
	m.globalBase = global
	if provider, ok := host.(runtime.WALProvider); ok {
		m.wal = provider.WALManager()
		m.walProgress = provider.WALProgressStore()
		m.walWaiter = provider.WALWaiterStore()
	}
	m.writeAllowed = func() error { return nil }
	if provider, ok := host.(runtime.WALProvider); ok {
		if registry := provider.WALRegistryStore(); registry != nil {
			if err := registry.Register(recordTypeSemanticGlobal, semanticWALRecoveryApplier(m.applySemanticGlobal)); err != nil {
				return runtime.Abort(ModuleName, "wal", "register semantic global WAL applier", err)
			}
			if err := registry.Register(recordTypeSemanticSpace, semanticWALRecoveryApplier(m.applySemanticSpace)); err != nil {
				return runtime.Abort(ModuleName, "wal", "register semantic space WAL applier", err)
			}
			if err := registry.Register(recordTypeSemanticSpaceConditional, semanticWALRecoveryApplier(m.applySemanticSpace)); err != nil {
				return runtime.Abort(ModuleName, "wal", "register conditional semantic space WAL applier", err)
			}
			if err := registry.Register(recordTypeSemanticMaintenance, semanticWALRecoveryApplier(m.applySemanticMaintenance)); err != nil {
				return runtime.Abort(ModuleName, "wal", "register semantic maintenance WAL applier", err)
			}
		}
	}
	if m.wal != nil {
		m.global = &walGlobalManager{inner: global, module: m}
	} else {
		m.global = global
	}
	m.spaces = map[domainspace.SpaceID]storesemantic.SpaceManager{}
	m.maintenanceManagers = map[domainspace.SpaceID]storesemantic.MaintenanceManager{}
	if m.maintenanceConfig == (MaintenanceConfig{}) {
		m.maintenanceConfig = maintenanceConfigFromHost(host)
	}
	m.logger = host.Log()
	if m.gate == nil {
		m.gate = quiesce.NewGate(ModuleName)
	}
	if _, ok := host.(runtime.QuiesceRegistrar); ok {
		if err := host.(runtime.QuiesceRegistrar).RegisterQuiesceParticipant(m.gate); err != nil {
			return runtime.Abort(ModuleName, "quiesce", "register semantic quiesce participant", err)
		}
	}
	if logger := host.Log(); logger != nil {
		if m.maintenanceConfig.Enabled {
			logger.Info("semantic maintenance configured", "analyzer_interval", m.maintenanceConfig.AnalyzerInterval.String(), "worker_interval", m.maintenanceConfig.WorkerInterval.String(), "worker_count", m.maintenanceConfig.WorkerCount, "max_batch_size", m.maintenanceConfig.MaxBatchSize)
		} else {
			logger.Info("semantic maintenance disabled")
		}
	}
	if err := m.rebuildInferenceProjection(ctx); err != nil {
		return runtime.Abort(ModuleName, "inference_projection", "failed to rebuild inference projection", err)
	}
	return runtime.OK(ModuleName)
}

func (m *Module) Start(ctx context.Context) error {
	m.startProviderBudgetTransitionReconciler(ctx)
	if !m.maintenanceConfig.Enabled {
		return nil
	}
	m.startMaintenance(ctx)
	if m.logger != nil {
		m.logger.Info("semantic maintenance started", "analyzer_interval", m.maintenanceConfig.AnalyzerInterval.String(), "worker_interval", m.maintenanceConfig.WorkerInterval.String(), "worker_count", m.maintenanceConfig.WorkerCount, "max_batch_size", m.maintenanceConfig.MaxBatchSize)
	}
	return nil
}

func (m *Module) Stop(ctx context.Context) error {
	m.mu.Lock()
	cancel := m.maintenanceCancel
	budgetCancel := m.budgetTransitionCancel
	m.maintenanceCancel = nil
	m.budgetTransitionCancel = nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if budgetCancel != nil {
		budgetCancel()
	}
	done := make(chan struct{})
	go func() {
		m.maintenanceWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		return ctx.Err()
	}
	m.clearMaintenanceManagers()
	m.mu.Lock()
	m.maintenanceRunning = false
	m.maintenanceStarted = time.Time{}
	m.mu.Unlock()
	return nil
}

func (m *Module) startMaintenance(parent context.Context) {
	m.mu.Lock()
	if m.maintenanceRunning {
		m.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(parent)
	m.maintenanceCancel = cancel
	m.maintenanceRunning = true
	m.maintenanceStarted = time.Now().UTC()
	m.mu.Unlock()
	m.maintenanceWG.Add(2)
	go m.maintenanceLoop(ctx, "analyzer", m.maintenanceConfig.AnalyzerInterval, m.runAnalyzerOnce)
	go m.maintenanceLoop(ctx, "worker", m.maintenanceConfig.WorkerInterval, m.runWorkerOnce)
}

func (m *Module) Close() error {
	return m.Stop(context.Background())
}

func (m *Module) MaintenanceRunning() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.maintenanceRunning
}

func (m *Module) MaintenanceStats() MaintenanceStats {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stats
}

func (m *Module) Status(ctx context.Context) runtime.ServiceStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	state := "disabled"
	if m.maintenanceConfig.Enabled {
		state = "stopped"
	}
	if m.maintenanceRunning {
		state = "running"
	}
	return runtime.ServiceStatus{Name: ModuleName, State: state, Started: m.maintenanceRunning, StartedAt: m.maintenanceStarted}
}

func (m *Module) maintenanceLoop(ctx context.Context, name string, interval time.Duration, fn func(context.Context) error) {
	defer m.maintenanceWG.Done()
	if interval <= 0 {
		interval = 5 * time.Second
	}
	m.runMaintenanceTask(ctx, name, fn)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.runMaintenanceTask(ctx, name, fn)
		}
	}
}

func (m *Module) runMaintenanceTask(ctx context.Context, name string, fn func(context.Context) error) {
	release, err := m.enterWork(ctx)
	if err != nil {
		if m.logger != nil {
			m.logger.Warn("semantic maintenance skipped", "loop", name, "error", err)
		}
		return
	}
	defer release()
	if err := fn(ctx); err != nil && !errors.Is(err, context.Canceled) {
		m.recordMaintenanceRun(name, err)
		if m.logger != nil {
			m.logger.Warn("semantic maintenance loop failed", "loop", name, "error", err)
		}
		return
	}
	m.recordMaintenanceRun(name, nil)
}

func (m *Module) enterWork(ctx context.Context) (func(), error) {
	if entered, _ := ctx.Value(semanticGateContextKey{}).(bool); entered {
		return func() {}, nil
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

func (m *Module) recordMaintenanceRun(name string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	switch name {
	case "analyzer":
		m.stats.AnalyzerRuns++
		m.stats.LastAnalyzerAt = now
		m.stats.LastAnalyzerError = errorString(err)
	case "worker":
		m.stats.WorkerRuns++
		m.stats.LastWorkerAt = now
		m.stats.LastWorkerError = errorString(err)
		if err != nil {
			m.stats.LastWorkerErrorAt = now
		} else {
			m.stats.LastWorkerSuccessAt = now
		}
	}
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (m *Module) runAnalyzerOnce(ctx context.Context) error {
	spaces, err := m.ListSpaceManagers(ctx)
	if err != nil {
		return err
	}
	var out error
	for _, space := range spaces {
		if _, err := m.AnalyzeDirtyWork(ctx, AnalyzeInput{SpaceID: space.SpaceID}); err != nil {
			out = errors.Join(out, err)
		}
	}
	return out
}

func (m *Module) runWorkerOnce(ctx context.Context) error {
	spaces, err := m.ListSpaceManagers(ctx)
	if err != nil {
		return err
	}
	var out error
	for _, space := range spaces {
		if _, err := m.ProcessDirtyWork(ctx, ProcessInput{SpaceID: space.SpaceID, Limit: m.maintenanceConfig.MaxBatchSize}); err != nil {
			out = errors.Join(out, err)
		}
	}
	return out
}

func (m *Module) BeginMutation(ctx context.Context) (context.Context, func(), error) {
	release, err := m.enterWork(ctx)
	if err != nil {
		return ctx, nil, err
	}
	return context.WithValue(ctx, semanticGateContextKey{}, true), release, nil
}

func (m *Module) GlobalManager() storesemantic.GlobalManager {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.wal != nil || m.raftGroups != nil {
		return m.global
	}
	// Semantic admin/provisioning commands are still being migrated to daemon APIs.
	// Reload the file-backed global manager on demand so client semantic search can
	// observe metadata written by those embedded/admin workflows without a daemon restart.
	mgr := storesemantic.NewGlobalManager()
	if err := mgr.Init(context.Background(), filepath.Join(m.dataDir, "meta")); err == nil {
		m.globalBase = mgr
		m.global = mgr
	}
	return m.global
}

func (m *Module) ListVectorRecords(ctx context.Context, spaceID domainspace.SpaceID, indexID domainsemantic.SemanticIndexID) ([]domainsemantic.AdvancedEmbeddingRecord, error) {
	if leader, forward, err := m.shouldForwardRaftSemanticRead(spaceID); err != nil {
		return nil, err
	} else if m.raftGroups != nil && leader == 0 {
		return nil, fmt.Errorf("semantic raft partition for space %s has no leader", spaceID)
	} else if forward {
		var res raftSemanticVectorRecordsResponse
		if err := m.forwardRaftSemanticRead(ctx, leader, raftSemanticReadRequest{Op: "list_vector_records", SpaceID: spaceID, IndexID: indexID}, &res); err != nil {
			return nil, err
		}
		return res.Records, nil
	}
	return m.localVectorBackend().ListRecords(ctx, spaceID, indexID)
}

func (m *Module) PurgeVectorIndex(ctx context.Context, spaceID domainspace.SpaceID, indexID domainsemantic.SemanticIndexID) error {
	release, err := m.enterWork(ctx)
	if err != nil {
		return err
	}
	defer release()
	if leader, forward, err := m.shouldForwardRaftSemanticRead(spaceID); err != nil {
		return err
	} else if m.raftGroups != nil && leader == 0 {
		return fmt.Errorf("semantic raft partition for space %s has no leader", spaceID)
	} else if forward {
		var res struct{}
		return m.forwardRaftSemanticRead(ctx, leader, raftSemanticReadRequest{Op: "purge_vector_index", SpaceID: spaceID, IndexID: indexID}, &res)
	}
	return m.localVectorBackend().PurgeIndex(ctx, spaceID, indexID)
}

func (m *Module) localVectorBackend() vectorstore.MycelFileBackend {
	return vectorstore.MycelFileBackend{GraphsDir: filepath.Join(m.dataDir, "graphs"), Encryption: m.encryption}
}

func (m *Module) EncryptSecret(ctx context.Context, plain string) (*domainsemantic.EncryptedSecretPayload, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.encryption == nil || !m.encryption.Enabled() {
		return nil, fmt.Errorf("encryption at rest is required for inline secrets")
	}
	ciphertext, err := m.encryption.EncryptRecord(ctx, []byte(plain), []byte("inference-secret:v1"))
	if err != nil {
		return nil, err
	}
	return &domainsemantic.EncryptedSecretPayload{Algorithm: "MYCEL-ENVELOPE-V1", CipherB64: base64.StdEncoding.EncodeToString(ciphertext)}, nil
}

func (m *Module) ListSpaceManagers(ctx context.Context) ([]SpaceSemanticManager, error) {
	return m.listSpaceManagers(ctx, false)
}

func (m *Module) listBaseSpaceManagers(ctx context.Context) ([]SpaceSemanticManager, error) {
	return m.listSpaceManagers(ctx, true)
}

func (m *Module) listSpaceManagers(ctx context.Context, baseOnly bool) ([]SpaceSemanticManager, error) {
	graphsDir := filepath.Join(m.dataDir, "graphs")
	entries, err := os.ReadDir(graphsDir)
	if err != nil {
		if os.IsNotExist(err) {
			return []SpaceSemanticManager{}, nil
		}
		return nil, err
	}
	out := []SpaceSemanticManager{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		id, err := uuid.Parse(entry.Name())
		if err != nil || id == uuid.Nil {
			continue
		}
		spaceID := domainspace.SpaceID(id)
		var mgr storesemantic.SpaceManager
		if baseOnly {
			mgr, err = m.baseSpaceManager(ctx, spaceID)
		} else {
			mgr, err = m.SpaceManager(ctx, spaceID)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, SpaceSemanticManager{SpaceID: spaceID, Manager: mgr})
	}
	return out, nil
}

func (m *Module) MaintenanceManager(ctx context.Context, spaceID domainspace.SpaceID) (storesemantic.MaintenanceManager, error) {
	mgr, err := m.baseMaintenanceManager(ctx, spaceID)
	if err != nil {
		return nil, err
	}
	if m.wal != nil || m.raftGroups != nil {
		return &walMaintenanceManager{inner: mgr, module: m, spaceID: spaceID}, nil
	}
	return mgr, nil
}

func (m *Module) baseMaintenanceManager(ctx context.Context, spaceID domainspace.SpaceID) (storesemantic.MaintenanceManager, error) {
	if spaceID == domainspace.SpaceID(uuid.Nil) {
		return nil, fmt.Errorf("space_id is required")
	}
	m.mu.Lock()
	if m.maintenanceManagers == nil {
		m.maintenanceManagers = map[domainspace.SpaceID]storesemantic.MaintenanceManager{}
	}
	if mgr := m.maintenanceManagers[spaceID]; mgr != nil {
		m.mu.Unlock()
		return mgr, nil
	}
	mgr := storesemantic.NewMaintenanceManager()
	if err := mgr.Init(ctx, m.maintenanceDir(spaceID), spaceID); err != nil {
		m.mu.Unlock()
		return nil, err
	}
	m.maintenanceManagers[spaceID] = mgr
	m.mu.Unlock()
	return mgr, nil
}

func (m *Module) clearMaintenanceManagers() {
	m.mu.Lock()
	managers := m.maintenanceManagers
	m.maintenanceManagers = map[domainspace.SpaceID]storesemantic.MaintenanceManager{}
	m.mu.Unlock()
	for _, mgr := range managers {
		if closer, ok := mgr.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
	}
}

func (m *Module) maintenanceDir(spaceID domainspace.SpaceID) string {
	return filepath.Join(m.dataDir, "graphs", spaceID.String(), "semantic", "maintenance")
}

func (m *Module) DirtyEventAppender(ctx context.Context, spaceID domainspace.SpaceID) (semanticmaintenance.DirtyEventAppender, error) {
	mgr, err := m.MaintenanceManager(ctx, spaceID)
	if err != nil {
		return semanticmaintenance.DirtyEventAppender{}, err
	}
	return semanticmaintenance.DirtyEventAppender{MaintenanceManager: mgr}, nil
}

func (m *Module) SpaceManager(ctx context.Context, spaceID domainspace.SpaceID) (storesemantic.SpaceManager, error) {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return nil, err
	}
	if m.wal != nil || m.raftGroups != nil {
		return &walSpaceManager{inner: mgr, module: m, spaceID: spaceID}, nil
	}
	return mgr, nil
}

func (m *Module) baseSpaceManager(ctx context.Context, spaceID domainspace.SpaceID) (storesemantic.SpaceManager, error) {
	if spaceID == domainspace.SpaceID(uuid.Nil) {
		return nil, fmt.Errorf("space_id is required")
	}
	// Reload per request so daemon client reads observe semantic admin/provisioning
	// changes made by still-embedded workflows.
	mgr := storesemantic.NewSpaceManager()
	if err := mgr.Init(ctx, m.spaceSemanticDir(spaceID), spaceID); err != nil {
		return nil, err
	}
	return mgr, nil
}

func (m *Module) spaceSemanticDir(spaceID domainspace.SpaceID) string {
	return filepath.Join(m.dataDir, "graphs", spaceID.String(), "semantic")
}

func (m *Module) spaceInferenceProjectionDir(spaceID domainspace.SpaceID) string {
	return filepath.Join(m.dataDir, "graphs", spaceID.String(), "inference")
}

func (m *Module) GetMaintenanceStatus(ctx context.Context, in MaintenanceStatusInput) (MaintenanceStatus, error) {
	maintenanceMgr, err := m.MaintenanceManager(ctx, in.SpaceID)
	if err != nil {
		return MaintenanceStatus{}, err
	}
	items, err := maintenanceMgr.ListDirtyWorkItems(ctx)
	if err != nil {
		return MaintenanceStatus{}, err
	}
	events, err := maintenanceMgr.ListGraphDirtyEvents(ctx)
	if err != nil {
		return MaintenanceStatus{}, err
	}
	indexes, err := m.SpaceManager(ctx, in.SpaceID)
	if err != nil {
		return MaintenanceStatus{}, err
	}
	states, err := indexes.ListIndexStates(ctx)
	if err != nil {
		return MaintenanceStatus{}, err
	}
	now := time.Now().UTC()
	status := MaintenanceStatus{Enabled: m.maintenanceConfig.Enabled, ThrottleState: "ok"}
	for _, item := range items {
		switch domainsemantic.SemanticDirtyWorkStatus(item.Status) {
		case domainsemantic.SemanticDirtyWorkStatusPending:
			if item.LastError != "" || item.LastErrorCategory != "" {
				status.QueueDepthFailedRetryable++
			} else {
				status.QueueDepthPending++
			}
			if !item.CreatedAt.IsZero() {
				age := now.Sub(item.CreatedAt)
				if status.OldestPendingAge == 0 || age > status.OldestPendingAge {
					status.OldestPendingAge = age
				}
			}
		case domainsemantic.SemanticDirtyWorkStatusRunning:
			status.QueueDepthRunning++
		case domainsemantic.SemanticDirtyWorkStatusFailed:
			status.QueueDepthFailedPermanent++
		}
	}
	for _, event := range events {
		if event.CommittedAt.After(status.LastDirtyEventAt) {
			status.LastDirtyEventAt = event.CommittedAt
		}
	}
	for _, state := range states {
		if state.UpdatedAt.After(status.LastAnalyzedAt) {
			status.LastAnalyzedAt = state.UpdatedAt
		}
	}
	stats := m.MaintenanceStats()
	status.AnalyzerRuns = stats.AnalyzerRuns
	status.WorkerRuns = stats.WorkerRuns
	status.LastWorkerSuccessAt = stats.LastWorkerSuccessAt
	status.LastWorkerErrorAt = stats.LastWorkerErrorAt
	if stats.LastAnalyzerError != "" || stats.LastWorkerError != "" {
		status.Degraded = true
		status.DegradedReason = firstNonEmpty(stats.LastAnalyzerError, stats.LastWorkerError)
	}
	return status, nil
}

func (m *Module) ListMaintenanceWork(ctx context.Context, in MaintenanceWorkListInput) ([]MaintenanceWorkItem, error) {
	maintenanceMgr, err := m.MaintenanceManager(ctx, in.SpaceID)
	if err != nil {
		return nil, err
	}
	items, err := maintenanceMgr.ListDirtyWorkItems(ctx)
	if err != nil {
		return nil, err
	}
	out := []MaintenanceWorkItem{}
	for _, item := range items {
		if in.Status != "" && string(item.Status) != in.Status {
			continue
		}
		if in.SemanticRuleID != uuid.Nil && item.EffectiveSemanticRuleID() != in.SemanticRuleID {
			continue
		}
		if in.EmbeddingBindingKey != "" && item.EmbeddingBindingKey != in.EmbeddingBindingKey {
			continue
		}
		out = append(out, toMaintenanceWorkItem(item))
		if in.Limit > 0 && len(out) >= in.Limit {
			break
		}
	}
	return out, nil
}

func (m *Module) RetryMaintenanceWork(ctx context.Context, in MaintenanceWorkControlInput) (MaintenanceWorkItem, error) {
	release, err := m.enterWork(ctx)
	if err != nil {
		return MaintenanceWorkItem{}, err
	}
	defer release()
	return m.mutateMaintenanceWork(ctx, in, func(item domainsemantic.SemanticDirtyWorkItem) domainsemantic.SemanticDirtyWorkItem {
		item.Status = domainsemantic.SemanticDirtyWorkStatusPending
		item.ClaimedBy = ""
		item.ClaimedUntil = nil
		item.EarliestRunAt = nil
		item.LastError = ""
		item.LastErrorCategory = ""
		item.FailedAt = nil
		item.CompletedAt = nil
		return item
	})
}

func (m *Module) CancelMaintenanceWork(ctx context.Context, in MaintenanceWorkControlInput) (MaintenanceWorkItem, error) {
	release, err := m.enterWork(ctx)
	if err != nil {
		return MaintenanceWorkItem{}, err
	}
	defer release()
	return m.mutateMaintenanceWork(ctx, in, func(item domainsemantic.SemanticDirtyWorkItem) domainsemantic.SemanticDirtyWorkItem {
		item.Status = domainsemantic.SemanticDirtyWorkStatusCancelled
		item.ClaimedBy = ""
		item.ClaimedUntil = nil
		item.LastError = "cancelled by operator"
		item.LastErrorCategory = "cancelled"
		return item
	})
}

func (m *Module) mutateMaintenanceWork(ctx context.Context, in MaintenanceWorkControlInput, mutate func(domainsemantic.SemanticDirtyWorkItem) domainsemantic.SemanticDirtyWorkItem) (MaintenanceWorkItem, error) {
	if in.WorkItemID == uuid.Nil {
		return MaintenanceWorkItem{}, fmt.Errorf("work_item_id is required")
	}
	maintenanceMgr, err := m.MaintenanceManager(ctx, in.SpaceID)
	if err != nil {
		return MaintenanceWorkItem{}, err
	}
	items, err := maintenanceMgr.ListDirtyWorkItems(ctx)
	if err != nil {
		return MaintenanceWorkItem{}, err
	}
	for _, item := range items {
		if item.ID != in.WorkItemID {
			continue
		}
		unlockFence, err := m.lockSemanticPublication(ctx, "maintenance-control", item.SpaceID, item.EffectiveSemanticRuleID())
		if err != nil {
			return MaintenanceWorkItem{}, err
		}
		defer unlockFence()
		// Reload after acquiring the rule fence so cancellation cannot overwrite a
		// worker completion observed in the first read.
		current, reloadErr := maintenanceMgr.ListDirtyWorkItems(ctx)
		if reloadErr != nil {
			return MaintenanceWorkItem{}, reloadErr
		}
		found := false
		for _, candidate := range current {
			if candidate.ID == item.ID {
				item = candidate
				found = true
				break
			}
		}
		if !found {
			return MaintenanceWorkItem{}, fmt.Errorf("semantic maintenance work item %s not found", in.WorkItemID)
		}
		item = mutate(item)
		updated, err := maintenanceMgr.UpsertDirtyWorkItem(ctx, item)
		if err != nil {
			return MaintenanceWorkItem{}, err
		}
		return toMaintenanceWorkItem(updated), nil
	}
	return MaintenanceWorkItem{}, fmt.Errorf("semantic maintenance work item %s not found", in.WorkItemID)
}

func toMaintenanceWorkItem(item domainsemantic.SemanticDirtyWorkItem) MaintenanceWorkItem {
	out := MaintenanceWorkItem{ID: item.ID, SpaceID: item.SpaceID, DomainID: item.DomainID, SemanticRuleID: item.EffectiveSemanticRuleID(), EmbeddingBindingKey: item.EmbeddingBindingKey, SemanticIndexID: item.SemanticIndexID, TargetNodeID: item.TargetNodeID, Action: string(item.Action), Status: string(item.Status), AttemptCount: item.Attempts, LastErrorCategory: item.LastErrorCategory, LastErrorMessageSanitized: sanitizeMaintenanceError(item.LastError), CreatedAt: item.CreatedAt, UpdatedAt: item.UpdatedAt, FirstGraphRevision: item.FirstGraphRevision, LastGraphRevision: item.LastGraphRevision, Generation: uint64(item.Generation)}
	if item.EarliestRunAt != nil {
		out.NotBefore = *item.EarliestRunAt
	}
	if item.ClaimedUntil != nil {
		out.ClaimedUntil = *item.ClaimedUntil
	}
	return out
}

func sanitizeMaintenanceError(value string) string {
	lower := strings.ToLower(strings.TrimSpace(value))
	switch {
	case strings.Contains(lower, "capacity exhausted"):
		return "semantic reliability frontier capacity exhausted; rebuild required"
	case strings.Contains(lower, "catch-up iteration limit"):
		return "semantic rebuild catch-up iteration limit reached"
	case strings.Contains(lower, "stale semantic"):
		return "stale semantic work rejected"
	case strings.Contains(lower, "timeout") || strings.Contains(lower, "deadline"):
		return "semantic provider timeout"
	case strings.Contains(lower, "rate limit") || strings.Contains(lower, "429"):
		return "semantic provider rate limited"
	case strings.Contains(lower, "credential") || strings.Contains(lower, "unauthorized") || strings.Contains(lower, "permission") || strings.Contains(lower, "policy"):
		return "semantic provider authorization failed"
	case strings.Contains(lower, "configuration") || strings.Contains(lower, "not found") || strings.Contains(lower, "disabled") || strings.Contains(lower, "invalid"):
		return "semantic configuration failed"
	case strings.Contains(lower, "vector"):
		return "semantic vector store failed"
	case lower == "":
		return ""
	default:
		return "semantic maintenance failed"
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func (m *Module) ListRules(ctx context.Context, spaceID domainspace.SpaceID, domainID graph.DomainID) ([]domainsemantic.SemanticGenerationRule, error) {
	mgr, err := m.SpaceManager(ctx, spaceID)
	if err != nil {
		return nil, err
	}
	rules, err := mgr.ListSemanticRules(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]domainsemantic.SemanticGenerationRule, 0, len(rules))
	for _, rule := range rules {
		if rule.SpaceID == spaceID && rule.DomainID == domainID {
			out = append(out, rule)
		}
	}
	return out, nil
}

func (m *Module) ListIndexes(ctx context.Context, spaceID domainspace.SpaceID, domainID graph.DomainID) ([]domainsemantic.SemanticIndex, error) {
	mgr, err := m.SpaceManager(ctx, spaceID)
	if err != nil {
		return nil, err
	}
	indexes, err := mgr.ListSemanticIndexes(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]domainsemantic.SemanticIndex, 0, len(indexes))
	for _, index := range indexes {
		if index.SpaceID == spaceID && index.DomainID == domainID && domainsemantic.IsSearchSemanticIndexPurpose(index.Purpose) {
			out = append(out, index)
		}
	}
	return out, nil
}

func (m *Module) AnalyzeDirtyWork(ctx context.Context, in AnalyzeInput) (result semanticmaintenance.AnalyzeResult, err error) {
	if err = m.validateSemanticOperationLeadership(ctx, in.SpaceID); err != nil {
		return semanticmaintenance.AnalyzeResult{}, err
	}
	defer func() {
		if err == nil {
			err = m.validateSemanticOperationLeadership(ctx, in.SpaceID)
		}
	}()
	release, err := m.enterWork(ctx)
	if err != nil {
		return semanticmaintenance.AnalyzeResult{}, err
	}
	defer release()
	mgr, err := m.SpaceManager(ctx, in.SpaceID)
	if err != nil {
		return semanticmaintenance.AnalyzeResult{}, err
	}
	maintenanceMgr, err := m.MaintenanceManager(ctx, in.SpaceID)
	if err != nil {
		return semanticmaintenance.AnalyzeResult{}, err
	}
	defer func() {
		if err == nil {
			_ = m.refreshManagedGenerationWork(ctx, in.SpaceID, maintenanceMgr)
		}
	}()
	reader, err := m.graphReader(ctx, in.SpaceID)
	if err != nil {
		return semanticmaintenance.AnalyzeResult{}, err
	}
	analyzer := semanticmaintenance.Analyzer{SpaceManager: mgr, MaintenanceManager: maintenanceMgr, GraphReader: reader, DirtyCooldown: m.maintenanceConfig.DirtyCooldown, MaxBatchSize: m.maintenanceConfig.MaxBatchSize, DirtyCooldownForTarget: m.schemaDirtyCooldownForTarget(reader), SkipIndex: m.skipSemanticDisabledIndex}
	rules, err := mgr.ListSemanticRules(ctx)
	if err != nil {
		return semanticmaintenance.AnalyzeResult{}, err
	}
	if len(rules) == 0 {
		return analyzer.AnalyzeOnce(ctx, semanticmaintenance.AnalyzeInput{SemanticRuleID: in.SemanticRuleID, EmbeddingBindingKey: in.EmbeddingBindingKey, SemanticIndexID: in.SemanticIndexID, Limit: in.Limit})
	}
	if in.SemanticRuleID != uuid.Nil {
		unlockFence, lockErr := m.lockSemanticPublication(ctx, "maintenance-analyze", in.SpaceID, in.SemanticRuleID)
		if lockErr != nil {
			return semanticmaintenance.AnalyzeResult{}, lockErr
		}
		defer unlockFence()
		return analyzer.AnalyzeOnce(ctx, semanticmaintenance.AnalyzeInput{SemanticRuleID: in.SemanticRuleID, EmbeddingBindingKey: in.EmbeddingBindingKey, SemanticIndexID: in.SemanticIndexID, Limit: in.Limit})
	}
	sort.Slice(rules, func(i, j int) bool { return rules[i].ID.String() < rules[j].ID.String() })
	result = semanticmaintenance.AnalyzeResult{}
	for _, rule := range rules {
		if !rule.Enabled || rule.ProviderBudgetTransition != "" {
			continue
		}
		limit := in.Limit
		if limit > 0 {
			limit -= result.ProcessedEvents
			if limit <= 0 {
				break
			}
		}
		unlockFence, lockErr := m.lockSemanticPublication(ctx, "maintenance-analyze", in.SpaceID, rule.ID)
		if lockErr != nil {
			return result, lockErr
		}
		current, analyzeErr := analyzer.AnalyzeOnce(ctx, semanticmaintenance.AnalyzeInput{SemanticRuleID: rule.ID, EmbeddingBindingKey: in.EmbeddingBindingKey, Limit: limit})
		unlockFence()
		result.ProcessedEvents += current.ProcessedEvents
		result.EnqueuedItems += current.EnqueuedItems
		if analyzeErr != nil {
			return result, analyzeErr
		}
	}
	return result, nil
}

func (m *Module) schemaDirtyCooldownForTarget(reader semanticmaintenance.GraphReader) func(context.Context, domainsemantic.SemanticIndex, graph.NodeID, time.Duration) (time.Duration, error) {
	if m.schemas == nil || reader == nil {
		return nil
	}
	return func(ctx context.Context, index domainsemantic.SemanticIndex, targetID graph.NodeID, fallback time.Duration) (time.Duration, error) {
		node, err := reader.GetNode(ctx, index.DomainID, targetID)
		if err != nil {
			return fallback, nil
		}
		schema, err := m.schemas.GetDomainSchema(ctx, index.DomainID)
		if errors.Is(err, schemamodel.ErrNotFound) {
			return fallback, nil
		}
		if err != nil {
			return fallback, err
		}
		if cooldown := semanticCooldownForNode(schema, node); cooldown > 0 {
			return cooldown, nil
		}
		return fallback, nil
	}
}

func semanticCooldownForNode(schema schemamodel.DomainSchema, node graph.Node) time.Duration {
	for _, nodeType := range schema.Normalize().NodeTypes {
		if !nodeType.Indexing.Semantic || nodeType.Indexing.SemanticDirtyCooldown <= 0 || len(nodeType.Labels) == 0 {
			continue
		}
		if graph.HasLabels(node, nodeType.Labels) {
			return nodeType.Indexing.SemanticDirtyCooldown
		}
	}
	return 0
}

// StopDirtyWork refuses new ProcessDirtyWork calls and cancels existing batch
// waits before the daemon stops receiving Raft traffic. It does not stop the
// Raft state machine or undo a submitted mutation. Any committed work claim
// remains subject to its normal lease expiry.
func (m *Module) StopDirtyWork() {
	m.initDirtyWorkLifetime()
	m.cancelDirtyWork()
}

func (m *Module) initDirtyWorkLifetime() {
	m.dirtyWorkLifetimeOnce.Do(func() {
		m.dirtyWorkLifetime, m.cancelDirtyWork = context.WithCancel(context.Background())
	})
}

func (m *Module) ProcessDirtyWork(ctx context.Context, in ProcessInput) (semanticmaintenance.WorkerResult, error) {
	m.initDirtyWorkLifetime()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Keep the caller's cancellation, deadline, and values; also release the
	// wait if the receiving daemon is shutting down before that caller is.
	unlink := context.AfterFunc(m.dirtyWorkLifetime, cancel)
	defer unlink()
	if m.dirtyWorkLifetime.Err() != nil {
		return semanticmaintenance.WorkerResult{}, status.Error(codes.Unavailable, "daemon is shutting down and is not admitting semantic dirty work")
	}
	if forwarded, result, err := m.forwardSemanticProcess(ctx, in); forwarded || err != nil {
		return result, err
	}
	var err error
	ctx, err = m.bindSemanticOperationLeadership(ctx, in.SpaceID)
	if err != nil {
		return semanticmaintenance.WorkerResult{}, err
	}
	release, err := m.enterWork(ctx)
	if err != nil {
		return semanticmaintenance.WorkerResult{}, err
	}
	defer release()
	mgr, err := m.SpaceManager(ctx, in.SpaceID)
	if err != nil {
		return semanticmaintenance.WorkerResult{}, err
	}
	maintenanceMgr, err := m.MaintenanceManager(ctx, in.SpaceID)
	if err != nil {
		return semanticmaintenance.WorkerResult{}, err
	}
	runner, err := m.backfillRunner(ctx, in.SpaceID, mgr)
	if err != nil {
		return semanticmaintenance.WorkerResult{}, err
	}
	res, err := semanticmaintenance.Worker{GlobalManager: m.GlobalManager(), SpaceManager: mgr, MaintenanceManager: maintenanceMgr, Backfill: runner, VectorBackend: runner.VectorBackend, Config: workerConfigFromDaemon(m.maintenanceConfig), SkipWorkItem: m.skipSemanticDisabledWorkItem, ResolveGeneration: m.semanticGenerationForWork, AuthorizeWorkItem: m.authorizeSemanticWorkItem, AcquireWorkItem: m.acquireSemanticWorkItem, Observer: m}.ProcessOnce(ctx, in.Limit)
	if err != nil {
		return res, err
	}
	if err := m.syncSemanticDirtyCounts(ctx, in.SpaceID, mgr, maintenanceMgr); err != nil {
		return res, err
	}
	if err := m.validateSemanticOperationLeadership(ctx, in.SpaceID); err != nil {
		return res, err
	}
	if err := m.advanceProjectionLeases(ctx, in.SpaceID); err != nil {
		return res, err
	}
	if err := m.validateSemanticOperationLeadership(ctx, in.SpaceID); err != nil {
		return res, err
	}
	return res, nil
}

func (m *Module) syncSemanticDirtyCounts(ctx context.Context, spaceID domainspace.SpaceID, mgr storesemantic.SpaceManager, maintenanceMgr storesemantic.MaintenanceManager) error {
	items, err := maintenanceMgr.ListDirtyWorkItems(ctx)
	if err != nil {
		return err
	}
	m.observeManagedGenerationWork(spaceID, items)
	now := time.Now().UTC()
	pendingRule := map[domainsemantic.SemanticRuleID]int{}
	pendingIndex := map[domainsemantic.SemanticIndexID]int{}
	for _, item := range items {
		if item.Status != domainsemantic.SemanticDirtyWorkStatusPending && item.Status != domainsemantic.SemanticDirtyWorkStatusRunning {
			continue
		}
		ruleID := item.EffectiveSemanticRuleID()
		if ruleID != uuid.Nil {
			pendingRule[ruleID]++
		}
		indexID := item.SemanticIndexID
		if indexID == uuid.Nil && ruleID != uuid.Nil {
			indexID = domainsemantic.SemanticIndexID(ruleID)
		}
		if indexID != uuid.Nil {
			pendingIndex[indexID]++
		}
	}
	ruleStates, err := mgr.ListSemanticRuleStates(ctx)
	if err != nil {
		return err
	}
	for _, state := range ruleStates {
		unlockFence, lockErr := m.lockSemanticPublication(ctx, "maintenance-dirty-counts", spaceID, state.SemanticRuleID)
		if lockErr != nil {
			return lockErr
		}
		current, reloadErr := mgr.ListSemanticRuleStates(ctx)
		if reloadErr != nil {
			unlockFence()
			return reloadErr
		}
		for _, candidate := range current {
			if candidate.SemanticRuleID == state.SemanticRuleID {
				state = candidate
				break
			}
		}
		state.DirtyCount = pendingRule[state.SemanticRuleID]
		state.UpdatedAt = now
		_, upsertErr := mgr.UpsertSemanticRuleState(ctx, state)
		unlockFence()
		if upsertErr != nil {
			return upsertErr
		}
	}
	indexStates, err := mgr.ListIndexStates(ctx)
	if err != nil {
		return err
	}
	for _, state := range indexStates {
		indexID := state.SemanticIndexID
		if indexID == uuid.Nil && state.SemanticRuleID != uuid.Nil {
			indexID = domainsemantic.SemanticIndexID(state.SemanticRuleID)
		}
		state.DirtyCount = pendingIndex[indexID]
		state.UpdatedAt = now
		if _, err := mgr.UpsertIndexState(ctx, state); err != nil {
			return err
		}
	}
	return nil
}

func (m *Module) refreshManagedGenerationWork(ctx context.Context, spaceID domainspace.SpaceID, manager storesemantic.MaintenanceManager) error {
	items, err := manager.ListDirtyWorkItems(ctx)
	if err != nil {
		return err
	}
	m.observeManagedGenerationWork(spaceID, items)
	return nil
}

func (m *Module) observeManagedGenerationWork(spaceID domainspace.SpaceID, items []domainsemantic.SemanticDirtyWorkItem) {
	now := time.Now().UTC()
	counts := map[string]uint64{"pending": 0, "retry_wait": 0, "running": 0, "failed": 0}
	for _, item := range items {
		switch item.Status {
		case domainsemantic.SemanticDirtyWorkStatusPending:
			if item.EarliestRunAt != nil && item.EarliestRunAt.After(now) {
				counts["retry_wait"]++
			} else {
				counts["pending"]++
			}
		case domainsemantic.SemanticDirtyWorkStatusRunning:
			counts["running"]++
		case domainsemantic.SemanticDirtyWorkStatusFailed:
			counts["failed"]++
		}
	}
	m.observabilityMu.Lock()
	if m.generationWorkBySpace == nil {
		m.generationWorkBySpace = map[domainspace.SpaceID]map[string]uint64{}
	}
	m.generationWorkBySpace[spaceID] = counts
	totals := map[string]uint64{"pending": 0, "retry_wait": 0, "running": 0, "failed": 0}
	for _, spaceCounts := range m.generationWorkBySpace {
		for state, count := range spaceCounts {
			totals[state] += count
		}
	}
	observer := m.observer
	m.observabilityMu.Unlock()
	if observer == nil {
		return
	}
	for _, state := range []string{"pending", "retry_wait", "running", "failed"} {
		observer.SetManagedGenerationWork(state, totals[state])
	}
}

func (m *Module) BackfillIndex(ctx context.Context, in semanticbackfill.Input) (semanticbackfill.Result, error) {
	if forwarded, result, err := m.forwardSemanticBackfill(ctx, in); forwarded || err != nil {
		return result, err
	}
	var err error
	ctx, err = m.bindSemanticOperationLeadership(ctx, in.SpaceID)
	if err != nil {
		return semanticbackfill.Result{}, err
	}
	release, err := m.enterWork(ctx)
	if err != nil {
		return semanticbackfill.Result{}, err
	}
	defer release()
	mgr, err := m.SpaceManager(ctx, in.SpaceID)
	if err != nil {
		return semanticbackfill.Result{}, err
	}
	indexes, err := mgr.ListSemanticIndexes(ctx)
	if err != nil {
		return semanticbackfill.Result{}, err
	}
	for _, index := range indexes {
		if index.ID == in.SemanticIndexID {
			if skip, err := m.skipSemanticDisabledIndex(ctx, index); err != nil {
				return semanticbackfill.Result{}, err
			} else if skip {
				return semanticbackfill.Result{}, fmt.Errorf("domain is excluded from semantic maintenance")
			}
			break
		}
	}
	var domainID graph.DomainID
	if in.SemanticRuleID != uuid.Nil {
		rules, listErr := mgr.ListSemanticRules(ctx)
		if listErr != nil {
			return semanticbackfill.Result{}, listErr
		}
		for _, rule := range rules {
			if rule.ID == in.SemanticRuleID {
				domainID = rule.DomainID
				break
			}
		}
	} else {
		for _, index := range indexes {
			if index.ID == in.SemanticIndexID {
				domainID = index.DomainID
				break
			}
		}
	}
	if !in.PinSourceGraphRevision && in.SourceGraphRevision == 0 && domainID != uuid.Nil {
		m.mu.Lock()
		revisions := m.graphRevisions
		m.mu.Unlock()
		if revisions != nil {
			revision, revisionErr := revisions.CurrentDomainRevision(ctx, in.SpaceID.String(), domainID.String())
			if revisionErr != nil {
				return semanticbackfill.Result{}, fmt.Errorf("read backfill graph revision: %w", revisionErr)
			}
			if revision > 0 {
				in.SourceGraphRevision = uint64(revision)
			}
		}
	}
	if domainID != uuid.Nil {
		in.PinSourceGraphRevision = true
	}
	if in.SemanticRuleID != uuid.Nil && strings.TrimSpace(in.EmbeddingBindingKey) != "" && (in.SemanticGeneration == 0 || strings.TrimSpace(in.RebuildEpoch) == "") {
		status, statusErr := m.GetReliabilityStatus(ctx, ReliabilityStatusInput{SpaceID: in.SpaceID, SemanticRuleID: in.SemanticRuleID, EmbeddingBindingKey: in.EmbeddingBindingKey})
		if statusErr != nil {
			return semanticbackfill.Result{}, statusErr
		}
		if in.SemanticGeneration == 0 {
			in.SemanticGeneration = status.SemanticGeneration
		}
		if strings.TrimSpace(in.RebuildEpoch) == "" {
			in.RebuildEpoch = status.Rebuild.RebuildEpoch
		}
	}
	if in.SemanticGeneration == 0 {
		in.SemanticGeneration = 1
	}
	runner, err := m.backfillRunner(ctx, in.SpaceID, mgr)
	if err != nil {
		return semanticbackfill.Result{}, err
	}
	result, err := runner.Run(ctx, in)
	if err != nil {
		return result, err
	}
	if in.SemanticRuleID != uuid.Nil && result.FailedCount == 0 && result.NextOffset == 0 && in.SourceGraphRevision > 0 && strings.TrimSpace(in.RebuildEpoch) == "" {
		status, statusErr := m.GetReliabilityStatus(ctx, ReliabilityStatusInput{SpaceID: in.SpaceID, SemanticRuleID: in.SemanticRuleID, EmbeddingBindingKey: in.EmbeddingBindingKey})
		if statusErr == nil {
			reliability := status.Rebuild
			reliability.EmbeddingBindingKey = in.EmbeddingBindingKey
			if in.SemanticGeneration > reliability.SemanticGeneration {
				reliability.SemanticGeneration = in.SemanticGeneration
			}
			if in.SourceGraphRevision > reliability.BaselineFreshThrough {
				reliability.BaselineFreshThrough = in.SourceGraphRevision
			}
			if in.RebuildEpoch != "" {
				reliability.RebuildEpoch = in.RebuildEpoch
			}
			if saveErr := m.transitionReliabilityState(ctx, in.SpaceID, in.SemanticRuleID, in.EmbeddingBindingKey, status.SemanticGeneration, status.Rebuild.RebuildEpoch, "", func(current *domainsemantic.SemanticReliabilityState) {
				*current = reliability
			}); saveErr != nil {
				return result, saveErr
			}
		}
	}
	if err := m.validateSemanticOperationLeadership(ctx, in.SpaceID); err != nil {
		return result, err
	}
	certifiesBaseline := in.Force && in.Reconcile && in.Offset == 0 && len(in.NodeIDs) == 0 && result.FailedCount == 0 && result.NextOffset == 0 && result.SelectedCount == result.TotalSelectedCount && in.SemanticRuleID != uuid.Nil
	nestedRebuild, _ := ctx.Value(semanticRebuildContextKey{}).(bool)
	if certifiesBaseline && !nestedRebuild {
		if err := m.completeSemanticBackfillBaseline(ctx, in); err != nil {
			return result, err
		}
		if err := m.saveProjectionLease(ctx, in.SpaceID, in.SemanticRuleID, in.EmbeddingBindingKey, in.SemanticGeneration, in.RebuildEpoch, in.SourceGraphRevision); err != nil {
			return result, err
		}
	}
	if err := m.validateSemanticOperationLeadership(ctx, in.SpaceID); err != nil {
		return result, err
	}
	return result, nil
}

func (m *Module) skipSemanticDisabledIndex(ctx context.Context, index domainsemantic.SemanticIndex) (bool, error) {
	return m.isSemanticDisabledDomain(ctx, index.DomainID)
}

func (m *Module) skipSemanticDisabledWorkItem(ctx context.Context, item domainsemantic.SemanticDirtyWorkItem) (bool, error) {
	return m.isSemanticDisabledDomain(ctx, item.DomainID)
}

func (m *Module) isSemanticDisabledDomain(ctx context.Context, domainID graph.DomainID) (bool, error) {
	if domainID == graph.DomainID(uuid.Nil) {
		return false, nil
	}
	domains := storedomains.NewManager()
	if err := domains.Init(ctx, filepath.Join(m.dataDir, "meta")); err != nil {
		return false, err
	}
	domain, err := domains.GetByID(ctx, domainID)
	if err != nil {
		return false, err
	}
	return !graph.DomainSemanticIndexingEnabled(domain), nil
}

func (m *Module) semanticEmbeddingConnector(global storesemantic.GlobalManager, actor identity.PrincipalID) semanticEmbedder {
	m.mu.Lock()
	invoker := m.inferenceInvoker
	m.mu.Unlock()
	return connectors.InferenceAdapter{Invoker: invoker}
}

type semanticEmbedder interface {
	Embed(ctx context.Context, in connectors.EmbedInput) (connectors.EmbeddingResponse, error)
}

func (m *Module) graphReader(ctx context.Context, spaceID domainspace.SpaceID) (semanticGraphReader, error) {
	if err := ctx.Err(); err != nil {
		return semanticGraphReader{}, err
	}
	m.mu.Lock()
	reader := m.graphs
	revisions := m.graphRevisions
	m.mu.Unlock()
	if reader == nil {
		return semanticGraphReader{}, fmt.Errorf("graph reader is not configured")
	}
	return semanticGraphReader{reader: reader, revisions: revisions, spaceID: spaceID}, nil
}

func (m *Module) backfillRunner(ctx context.Context, spaceID domainspace.SpaceID, mgr storesemantic.SpaceManager) (semanticbackfill.Runner, error) {
	reader, err := m.graphReader(ctx, spaceID)
	if err != nil {
		return semanticbackfill.Runner{}, err
	}
	global := m.GlobalManager()
	return semanticbackfill.Runner{GraphReader: reader, GlobalManager: global, SpaceManager: mgr, Connector: m.semanticEmbeddingConnector(global, ""), VectorBackend: m.localVectorBackend(), AcquirePublication: m.acquireSemanticPublication}, nil
}

type semanticGraphReader struct {
	reader       GraphReader
	revisions    GraphRevisionReader
	spaceID      domainspace.SpaceID
	baseRevision *int64
}

func (r semanticGraphReader) AtGraphRevision(revision uint64) semanticbackfill.GraphSourceReader {
	pinned := int64(revision)
	r.baseRevision = &pinned
	return r
}

func (r semanticGraphReader) GetNode(ctx context.Context, domainID graph.DomainID, id graph.NodeID) (graph.Node, error) {
	if r.reader == nil {
		return graph.Node{}, fmt.Errorf("graph reader is not configured")
	}
	tx, err := r.tx(ctx, domainID)
	if err != nil {
		return graph.Node{}, err
	}
	return r.reader.GetNode(ctx, tx, id.String())
}

func (r semanticGraphReader) Parent(ctx context.Context, domainID graph.DomainID, childID graph.NodeID) (*graph.Edge, error) {
	if r.reader == nil {
		return nil, fmt.Errorf("graph reader is not configured")
	}
	tx, err := r.tx(ctx, domainID)
	if err != nil {
		return nil, err
	}
	return r.reader.GetParent(ctx, tx, childID.String())
}

func (r semanticGraphReader) ListNodes(ctx context.Context, domainID graph.DomainID) ([]graph.Node, error) {
	if r.reader == nil {
		return nil, fmt.Errorf("graph reader is not configured")
	}
	tx, err := r.tx(ctx, domainID)
	if err != nil {
		return nil, err
	}
	return listAllGraphNodes(ctx, r.reader, tx)
}

func (r semanticGraphReader) ListEdges(ctx context.Context, domainID graph.DomainID) ([]graph.Edge, error) {
	if r.reader == nil {
		return nil, fmt.Errorf("graph reader is not configured")
	}
	tx, err := r.tx(ctx, domainID)
	if err != nil {
		return nil, err
	}
	return listAllGraphEdges(ctx, r.reader, tx)
}

func (r semanticGraphReader) tx(ctx context.Context, domainID graph.DomainID) (sessionmodel.GraphTransaction, error) {
	baseRevision := int64(0)
	if r.baseRevision != nil {
		baseRevision = *r.baseRevision
	} else if r.revisions != nil {
		rev, err := r.revisions.CurrentDomainRevision(ctx, r.spaceID.String(), domainID.String())
		if err != nil {
			return sessionmodel.GraphTransaction{}, err
		}
		baseRevision = rev
	}
	return sessionmodel.GraphTransaction{ID: "semantic-read-" + r.spaceID.String() + "-" + domainID.String(), SessionID: "semantic-read", PrincipalID: "semantic", SpaceID: r.spaceID.String(), DomainID: domainID.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: baseRevision}, nil
}

func listAllGraphNodes(ctx context.Context, reader GraphReader, tx sessionmodel.GraphTransaction) ([]graph.Node, error) {
	out := []graph.Node{}
	pageToken := ""
	for {
		nodes, next, err := reader.ListNodes(ctx, tx, 1000, pageToken)
		if err != nil {
			return nil, err
		}
		out = append(out, nodes...)
		if strings.TrimSpace(next) == "" {
			return out, nil
		}
		pageToken = next
	}
}

func listAllGraphEdges(ctx context.Context, reader GraphReader, tx sessionmodel.GraphTransaction) ([]graph.Edge, error) {
	out := []graph.Edge{}
	pageToken := ""
	for {
		edges, next, err := reader.ListEdges(ctx, tx, 1000, pageToken)
		if err != nil {
			return nil, err
		}
		out = append(out, edges...)
		if strings.TrimSpace(next) == "" {
			return out, nil
		}
		pageToken = next
	}
}

func maintenanceConfigFromHost(host runtime.Host) MaintenanceConfig {
	value := reflect.Indirect(reflect.ValueOf(host))
	if !value.IsValid() || value.Kind() != reflect.Struct {
		return MaintenanceConfig{}
	}
	configField := value.FieldByName("Config")
	if !configField.IsValid() {
		return MaintenanceConfig{}
	}
	semanticField := configField.FieldByName("SemanticMaintenance")
	if !semanticField.IsValid() {
		return MaintenanceConfig{}
	}
	return MaintenanceConfig{
		Enabled:                    boolField(semanticField, "Enabled"),
		DirtyCooldown:              durationField(semanticField, "DirtyCooldown"),
		AnalyzerInterval:           durationField(semanticField, "AnalyzerInterval"),
		WorkerInterval:             durationField(semanticField, "WorkerInterval"),
		WorkerCount:                intField(semanticField, "WorkerCount"),
		MaxBatchSize:               intField(semanticField, "MaxBatchSize"),
		MaxConcurrentProviderCalls: intField(semanticField, "MaxConcurrentProviderCalls"),
		MaxRequestsPerMinute:       intField(semanticField, "MaxRequestsPerMinute"),
		MaxTokensPerMinute:         intField(semanticField, "MaxTokensPerMinute"),
		ProviderDefaults:           throttleField(semanticField, "ProviderDefaults"),
		CredentialDefaults:         throttleField(semanticField, "CredentialDefaults"),
	}
}

func boolField(value reflect.Value, name string) bool {
	field := value.FieldByName(name)
	return field.IsValid() && field.Kind() == reflect.Bool && field.Bool()
}

func intField(value reflect.Value, name string) int {
	field := value.FieldByName(name)
	if !field.IsValid() {
		return 0
	}
	switch field.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return int(field.Int())
	default:
		return 0
	}
}

func durationField(value reflect.Value, name string) time.Duration {
	field := value.FieldByName(name)
	if !field.IsValid() {
		return 0
	}
	if duration, ok := field.Interface().(time.Duration); ok {
		return duration
	}
	return 0
}

func throttleField(value reflect.Value, name string) ThrottleConfig {
	field := value.FieldByName(name)
	if !field.IsValid() || field.Kind() != reflect.Struct {
		return ThrottleConfig{}
	}
	return ThrottleConfig{
		MaxConcurrentCalls:   intField(field, "MaxConcurrentCalls"),
		MaxRequestsPerMinute: intField(field, "MaxRequestsPerMinute"),
		MaxTokensPerMinute:   intField(field, "MaxTokensPerMinute"),
	}
}

func workerConfigFromDaemon(cfg MaintenanceConfig) semanticmaintenance.WorkerConfig {
	lease := cfg.WorkerInterval * 3
	if lease <= 0 {
		lease = 5 * time.Minute
	}
	retryBase := cfg.WorkerInterval
	if retryBase <= 0 {
		retryBase = 30 * time.Second
	}
	return semanticmaintenance.WorkerConfig{WorkerCount: cfg.WorkerCount, MaxBatchSize: cfg.MaxBatchSize, LeaseDuration: lease, ClaimedBy: "myceld-semantic-worker", RetryBaseDelay: retryBase, RetryMaxDelay: 15 * time.Minute}
}

func (m *Module) Search(ctx context.Context, in SearchInput) (semanticsearch.Result, error) {
	trace, stopTrace := m.beginSemanticSearchCancellationTrace(ctx, "resolve-route")
	defer stopTrace()
	if leader, forward, err := m.shouldForwardRaftSemanticRead(in.SpaceID); err != nil {
		return semanticsearch.Result{}, err
	} else if m.raftGroups != nil && leader == 0 {
		return semanticsearch.Result{}, fmt.Errorf("semantic raft partition for space %s has no leader", in.SpaceID)
	} else if forward {
		trace.SetStage("forward-to-leader")
		var res raftSemanticSearchResponse
		if err := m.forwardRaftSemanticRead(ctx, leader, raftSemanticReadRequest{Op: "search", SpaceID: in.SpaceID, Search: in}, &res); err != nil {
			return semanticsearch.Result{}, err
		}
		if err := ctx.Err(); err != nil {
			return semanticsearch.Result{}, err
		}
		return res.Result, nil
	}
	stopTrace()
	return m.searchLocal(ctx, in)
}

func (m *Module) searchLocal(ctx context.Context, in SearchInput) (semanticsearch.Result, error) {
	trace, stopTrace := m.beginSemanticSearchCancellationTrace(ctx, "bind-leadership")
	defer stopTrace()
	var err error
	ctx, err = m.bindSemanticOperationLeadership(ctx, in.SpaceID)
	if err != nil {
		return semanticsearch.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return semanticsearch.Result{}, err
	}
	trace.SetStage("validate-projection-before-search")
	projectionSnapshot, err := m.validateLocalProjectionForSearchWithRebuildBlock(ctx, in, true, nil)
	staleProjection := false
	var staleFreshness *semanticsearch.ProjectionFreshness
	if err != nil {
		if in.Consistency.AllowsLastGood() {
			staleFreshness, staleProjection, err = m.staleProjectionFallback(ctx, in, err)
			if err != nil {
				return semanticsearch.Result{}, err
			}
		}
		if !staleProjection {
			return semanticsearch.Result{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return semanticsearch.Result{}, err
	}
	trace.SetStage("open-space-manager")
	mgr, err := m.baseSpaceManager(ctx, in.SpaceID)
	if err != nil {
		return semanticsearch.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return semanticsearch.Result{}, err
	}
	global := m.GlobalManager()
	planner := semanticsearch.Planner{
		GlobalManager: global,
		SpaceManager:  mgr,
		Connector:     m.semanticEmbeddingConnector(global, in.ActorPrincipalID),
		VectorBackend: m.localVectorBackend(),
		ObserveStage: func(plannerStage string) {
			trace.SetStage("planner-" + plannerStage)
		},
	}
	trace.SetStage("planner-search")
	result, err := planner.Search(ctx, semanticsearch.Input{SpaceID: in.SpaceID, DomainID: in.DomainID, SemanticRuleIDs: in.SemanticRuleIDs, EmbeddingBindingKey: in.EmbeddingBindingKey, SemanticIndexIDs: in.SemanticIndexIDs, Text: in.Text, Limit: in.Limit, MinScore: in.MinScore, ActorPrincipalID: in.ActorPrincipalID})
	if err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	trace.SetStage("validate-projection-after-search")
	if projectionSnapshot != nil && !staleProjection {
		searchedBindings := make(map[semanticProjectionBindingKey]semanticProjectionObservation, len(result.ProjectionSearchBindings))
		for _, binding := range result.ProjectionSearchBindings {
			key := semanticProjectionBindingKey{ruleID: binding.SemanticRuleID, bindingKey: binding.EmbeddingBindingKey}
			observed, ok := projectionSnapshot[key]
			if !ok {
				return semanticsearch.Result{}, fmt.Errorf("semantic projection for rule %s binding %q changed provenance while searching", binding.SemanticRuleID, binding.EmbeddingBindingKey)
			}
			searchedBindings[key] = observed
		}
		if _, err := m.validateLocalProjectionForSearchWithRebuildBlock(ctx, in, false, searchedBindings); err != nil {
			return semanticsearch.Result{}, err
		}
		if err := ctx.Err(); err != nil {
			return semanticsearch.Result{}, err
		}
	}
	trace.SetStage("validate-leadership-after-search")
	if err := m.validateSemanticOperationLeadership(ctx, in.SpaceID); err != nil {
		return semanticsearch.Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return semanticsearch.Result{}, err
	}
	if staleFreshness != nil {
		result.SemanticFreshness = staleFreshness
	} else if freshness, freshnessErr := m.semanticSearchFreshness(ctx, in, result); freshnessErr != nil {
		return semanticsearch.Result{}, freshnessErr
	} else {
		result.SemanticFreshness = freshness
	}
	trace.SetStage("complete")
	return result, nil
}

func (m *Module) beginSemanticSearchCancellationTrace(ctx context.Context, stage string) (*semanticdiagnostics.CancellationTrace, func()) {
	return semanticdiagnostics.BeginCancellationTrace(ctx, m.logger, stage, "semantic search canceled")
}
