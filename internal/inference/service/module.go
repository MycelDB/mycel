package service

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/inference/connectors"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	inferencestorage "github.com/myceldb/mycel/internal/inference/storage"
	mycelruntime "github.com/myceldb/mycel/internal/runtime"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var _ mycelruntime.Service = (*Module)(nil)
var _ mycelruntime.StatusReporter = (*Module)(nil)
var _ mycelruntime.SnapshotReloadable = (*Module)(nil)
var _ Manager = (*Module)(nil)

type Module struct {
	mu                        sync.Mutex
	budgetMu                  sync.Mutex
	budgetApplyMu             sync.Mutex
	controlMu                 sync.RWMutex
	controlApplyMu            sync.Mutex
	observabilityMu           sync.Mutex
	controlPath               string
	controlState              inferenceControlState
	budgetPersistenceErr      error
	dataDir                   string
	globalBase                inferencestorage.GlobalManager
	global                    inferencestorage.GlobalManager
	usageBase                 inferencestorage.UsageLedger
	usage                     inferencestorage.UsageLedger
	encryption                *encryption.Service
	spaces                    map[string]inferencestorage.SpaceManager
	wal                       *wal.Manager
	walProgress               wal.AppliedLSNStore
	walWaiter                 *wal.ApplyWaiter
	writeAllowed              func() error
	useMutationWrappers       bool
	connectors                map[domaininference.ConnectorType]connectors.Connector
	secretResolver            SecretResolver
	principals                PrincipalStatusChecker
	embeddingTypes            EmbeddingTypeResolver
	authorizationSource       AuthorizationRevisionSource
	derivedProjectionErr      string
	faults                    *faultinject.Controller
	logger                    *slog.Logger
	gate                      *quiesce.Gate
	raftGroups                *consensus.MultiGroup
	startedAt                 time.Time
	observer                  ObservabilityObserver
	observedTerminals         map[string]struct{}
	managedQueryForwarder     ManagedQueryForwarder
	controlPlaneReadForwarder ControlPlaneReadForwarder
}

func NewModule() *Module {
	return &Module{spaces: map[string]inferencestorage.SpaceManager{}, connectors: defaultConnectors(), secretResolver: EnvelopeSecretResolver{}, gate: quiesce.NewGate(ModuleName), controlState: newInferenceControlState(), observedTerminals: map[string]struct{}{}}
}

func (m *Module) Name() string { return ModuleName }

func (m *Module) WithPrincipalStatusChecker(checker PrincipalStatusChecker) *Module {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.principals = checker
	return m
}

func (m *Module) SetEmbeddingTypeResolver(resolver EmbeddingTypeResolver) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.embeddingTypes = resolver
}

func (m *Module) SetObservabilityObserver(observer ObservabilityObserver) {
	m.observabilityMu.Lock()
	defer m.observabilityMu.Unlock()
	m.observer = observer
}

func (m *Module) embeddingTypeResolver() EmbeddingTypeResolver {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.embeddingTypes
}

func (m *Module) WithManagedQueryForwarder(forwarder ManagedQueryForwarder) *Module {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.managedQueryForwarder = forwarder
	return m
}

func (m *Module) managedQueryForwarderFor(ctx context.Context) ManagedQueryForwarder {
	return m.managedQueryForwarderForRequest(ctx, false)
}

func (m *Module) managedQueryForwarderForRequest(ctx context.Context, managedRequest bool) ManagedQueryForwarder {
	if !managedRequest && !inferenceruntime.IsManagedQueryContext(ctx) {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.managedQueryForwarder
}

func (m *Module) WithAuthorizationRevisionSource(source AuthorizationRevisionSource) *Module {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.authorizationSource = source
	return m
}

// WithFaultInjection installs an instance-scoped, disabled-by-default fault
// controller. Production construction does not call this method.
func (m *Module) WithFaultInjection(controller *faultinject.Controller) *Module {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.faults = controller
	return m
}

func (m *Module) hitFault(point faultinject.Point) error {
	m.mu.Lock()
	controller := m.faults
	m.mu.Unlock()
	return controller.Hit(point)
}

func (m *Module) authorizationRevisionSource() AuthorizationRevisionSource {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.authorizationSource
}

func (m *Module) principalStatusChecker() PrincipalStatusChecker {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.principals
}

func (m *Module) Init(ctx context.Context, host mycelruntime.Host) mycelruntime.InitResult {
	var enc *encryption.Service
	if provider, ok := host.(mycelruntime.EncryptionProvider); ok {
		enc = provider.EncryptionService()
	}
	global := inferencestorage.NewEncryptedGlobalManager(enc)
	if err := global.Init(ctx, filepath.Join(host.DataDir(), "meta", "inference_runtime")); err != nil {
		return mycelruntime.Abort(ModuleName, "store", "failed to open inference global store", err)
	}
	usage := inferencestorage.NewEncryptedUsageLedger(enc)
	if err := usage.Init(ctx, filepath.Join(host.DataDir(), "meta", "inference_runtime", "accounting")); err != nil {
		return mycelruntime.Abort(ModuleName, "store", "failed to open inference usage ledger", err)
	}
	if err := m.initInferenceControlPlane(ctx, host.DataDir(), enc); err != nil {
		return mycelruntime.Abort(ModuleName, "store", "failed to open inference control-plane store", err)
	}
	m.mu.Lock()
	m.dataDir = host.DataDir()
	m.globalBase = global
	m.usageBase = usage
	m.global = global
	m.usage = usage
	m.encryption = enc
	m.spaces = map[string]inferencestorage.SpaceManager{}
	if provider, ok := host.(mycelruntime.WALProvider); ok {
		m.wal = provider.WALManager()
		m.walProgress = provider.WALProgressStore()
		m.walWaiter = provider.WALWaiterStore()
	}
	useMutationWrappers := true
	m.writeAllowed = func() error { return nil }
	if gate, ok := host.(mycelruntime.LocalWriteGate); ok {
		m.writeAllowed = gate.RequireLocalWriteAllowed
	}
	m.useMutationWrappers = useMutationWrappers
	if useMutationWrappers {
		m.global = &walGlobalManager{inner: global, module: m}
		m.usage = &walUsageLedger{inner: usage, module: m}
	}
	if m.connectors == nil {
		m.connectors = defaultConnectors()
	}
	if m.secretResolver == nil {
		m.secretResolver = EnvelopeSecretResolver{}
	}
	m.logger = host.Log()
	m.startedAt = time.Now().UTC()
	if m.gate == nil {
		m.gate = quiesce.NewGate(ModuleName)
	}
	m.mu.Unlock()
	if provider, ok := host.(mycelruntime.WALProvider); ok {
		if registry := provider.WALRegistryStore(); registry != nil {
			if err := registry.Register(recordTypeInferenceGlobal, wal.ApplierFunc(m.applyInferenceGlobal)); err != nil {
				return mycelruntime.Abort(ModuleName, "wal", "register inference global WAL applier", err)
			}
			if err := registry.Register(recordTypeInferenceSpace, wal.ApplierFunc(m.applyInferenceSpace)); err != nil {
				return mycelruntime.Abort(ModuleName, "wal", "register inference space WAL applier", err)
			}
			if err := registry.Register(recordTypeInferenceUsage, wal.ApplierFunc(m.applyInferenceUsage)); err != nil {
				return mycelruntime.Abort(ModuleName, "wal", "register inference usage WAL applier", err)
			}
			if err := registry.Register(recordTypeInferenceBudget, wal.ApplierFunc(m.applyInferenceBudget)); err != nil {
				return mycelruntime.Abort(ModuleName, "wal", "register inference budget WAL applier", err)
			}
		}
	}
	if registrar, ok := host.(mycelruntime.QuiesceRegistrar); ok {
		if err := registrar.RegisterQuiesceParticipant(m.gate); err != nil {
			return mycelruntime.Abort(ModuleName, "quiesce", "register inference quiesce participant", err)
		}
	}
	if m.logger != nil {
		m.logger.Info("inference subsystem initialized")
	}
	return mycelruntime.OK(ModuleName)
}

func (m *Module) ReloadDerivedProjection(ctx context.Context) error {
	if m == nil || m.dataDir == "" {
		return nil
	}
	global := inferencestorage.NewEncryptedGlobalManager(m.encryption)
	if err := global.Init(ctx, filepath.Join(m.dataDir, "meta", "inference_runtime")); err != nil {
		return err
	}
	if err := m.initInferenceControlPlane(ctx, m.dataDir, m.encryption); err != nil {
		return err
	}
	m.mu.Lock()
	m.globalBase = global
	if m.useMutationWrappers {
		m.global = &walGlobalManager{inner: global, module: m}
	} else {
		m.global = global
	}
	m.spaces = map[string]inferencestorage.SpaceManager{}
	m.mu.Unlock()
	return nil
}

func (m *Module) GlobalManager() inferencestorage.GlobalManager {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.global
}

func (m *Module) UsageLedger() inferencestorage.UsageLedger {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.usage
}

func (m *Module) RequireLocalWriteAllowed() error {
	m.mu.Lock()
	fn := m.writeAllowed
	m.mu.Unlock()
	if fn == nil {
		return nil
	}
	return fn()
}

func (m *Module) RequireBudgetWriteAllowed() error {
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups != nil {
		group, ok := groups.Group(consensus.SystemGroupID)
		if ok && group != nil && group.Leader() != 0 {
			return nil
		}
		return status.Error(codes.Unavailable, "inference budget system group is unavailable")
	}
	return m.RequireLocalWriteAllowed()
}

func (m *Module) requireDerivedProjectionHealthy() error {
	m.mu.Lock()
	degraded := m.derivedProjectionErr
	m.mu.Unlock()
	if degraded == "" {
		return nil
	}
	return fmt.Errorf("inference projection is degraded: %s", degraded)
}

func (m *Module) markDerivedProjectionError(err error) error {
	if err == nil {
		return nil
	}
	m.mu.Lock()
	m.derivedProjectionErr = err.Error()
	logger := m.logger
	m.mu.Unlock()
	if logger != nil {
		logger.Warn("inference projection marked degraded", "error", err)
	}
	return err
}

func (m *Module) MarkDerivedProjectionHealthy() {
	m.mu.Lock()
	m.derivedProjectionErr = ""
	m.mu.Unlock()
}

// Derived sync methods update the standalone inference mirror from the
// raft-owned semantic catalog. They intentionally bypass the local write gate:
// semantic raft metadata is the authority, while this store is a rebuildable
// runtime projection used by inference execution paths.
func (m *Module) UpsertDerivedPackage(ctx context.Context, pkg domaininference.InferencePackage) (domaininference.InferencePackage, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.InferencePackage{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertPackage(ctx, pkg)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) DeleteDerivedPackage(ctx context.Context, id domaininference.InferencePackageID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeletePackage(ctx, id))
}

func (m *Module) UpsertDerivedEndpoint(ctx context.Context, endpoint domaininference.Endpoint) (domaininference.Endpoint, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.Endpoint{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertEndpoint(ctx, endpoint)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) UpsertDerivedModel(ctx context.Context, model domaininference.Model) (domaininference.Model, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.Model{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertModel(ctx, model)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) UpsertDerivedCapability(ctx context.Context, capability domaininference.Capability) (domaininference.Capability, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.Capability{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertCapability(ctx, capability)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) UpsertDerivedVectorStore(ctx context.Context, vectorStore domaininference.VectorStore) (domaininference.VectorStore, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.VectorStore{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertVectorStore(ctx, vectorStore)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) UpsertDerivedSecret(ctx context.Context, secret domaininference.Secret) (domaininference.Secret, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.Secret{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertSecret(ctx, secret)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) UpsertDerivedCredential(ctx context.Context, credential domaininference.Credential) (domaininference.Credential, error) {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return domaininference.Credential{}, fmt.Errorf("inference module is not initialized")
	}
	stored, err := mgr.UpsertCredential(ctx, credential)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) DeleteDerivedEndpoint(ctx context.Context, id domaininference.EndpointID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeleteEndpoint(ctx, id))
}

func (m *Module) DeleteDerivedModel(ctx context.Context, id domaininference.ModelID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeleteModel(ctx, id))
}

func (m *Module) DeleteDerivedCapability(ctx context.Context, id domaininference.CapabilityID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeleteCapability(ctx, id))
}

func (m *Module) DeleteDerivedVectorStore(ctx context.Context, id domaininference.VectorStoreID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeleteVectorStore(ctx, id))
}

func (m *Module) DeleteDerivedSecret(ctx context.Context, id domaininference.SecretID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeleteSecret(ctx, id))
}

func (m *Module) DeleteDerivedCredential(ctx context.Context, id domaininference.CredentialID) error {
	mgr := m.baseGlobalManager()
	if mgr == nil {
		return fmt.Errorf("inference module is not initialized")
	}
	return m.markDerivedProjectionError(mgr.DeleteCredential(ctx, id))
}

func (m *Module) UpsertDerivedProfile(ctx context.Context, spaceID string, profile domaininference.Profile) (domaininference.Profile, error) {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return domaininference.Profile{}, m.markDerivedProjectionError(err)
	}
	stored, err := mgr.UpsertProfile(ctx, profile)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) DeleteDerivedProfile(ctx context.Context, spaceID string, id domaininference.ProfileID) error {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return m.markDerivedProjectionError(err)
	}
	return m.markDerivedProjectionError(mgr.DeleteProfile(ctx, id))
}

func (m *Module) ListCachedDerivedProfiles(ctx context.Context, spaceID string) ([]domaininference.Profile, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return nil, false, fmt.Errorf("%w: spaceID is required", inferencestorage.ErrInvalidInput)
	}
	m.mu.Lock()
	mgr, ok := m.spaces[spaceID]
	if wrapped, wrappedOK := mgr.(*walSpaceManager); wrappedOK {
		mgr = wrapped.inner
	}
	m.mu.Unlock()
	if !ok {
		return nil, false, nil
	}
	profiles, err := mgr.ListProfiles(ctx)
	return profiles, true, err
}

func (m *Module) DeleteCachedDerivedProfile(ctx context.Context, spaceID string, id domaininference.ProfileID) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return fmt.Errorf("%w: spaceID is required", inferencestorage.ErrInvalidInput)
	}
	m.mu.Lock()
	mgr, ok := m.spaces[spaceID]
	if wrapped, wrappedOK := mgr.(*walSpaceManager); wrappedOK {
		mgr = wrapped.inner
	}
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("cached inference space not found")
	}
	deleter, ok := mgr.(interface {
		DeleteCachedProfile(context.Context, domaininference.ProfileID) error
	})
	if !ok {
		return fmt.Errorf("cached inference profile deletion is unsupported")
	}
	return deleter.DeleteCachedProfile(ctx, id)
}

func (m *Module) UpsertDerivedCredentialGrant(ctx context.Context, spaceID string, grant domaininference.CredentialGrant) (domaininference.CredentialGrant, error) {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return domaininference.CredentialGrant{}, m.markDerivedProjectionError(err)
	}
	stored, err := mgr.UpsertCredentialGrant(ctx, grant)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) DeleteDerivedCredentialGrant(ctx context.Context, spaceID string, id domaininference.CredentialGrantID) error {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return m.markDerivedProjectionError(err)
	}
	return m.markDerivedProjectionError(mgr.DeleteCredentialGrant(ctx, id))
}

func (m *Module) UpsertDerivedPolicy(ctx context.Context, spaceID string, policy domaininference.Policy) (domaininference.Policy, error) {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return domaininference.Policy{}, m.markDerivedProjectionError(err)
	}
	stored, err := mgr.UpsertPolicy(ctx, policy)
	return stored, m.markDerivedProjectionError(err)
}

func (m *Module) DeleteDerivedPolicy(ctx context.Context, spaceID string, id domaininference.PolicyID) error {
	mgr, err := m.baseSpaceManager(ctx, spaceID)
	if err != nil {
		return m.markDerivedProjectionError(err)
	}
	return m.markDerivedProjectionError(mgr.DeletePolicy(ctx, id))
}

func (m *Module) baseGlobalManager() inferencestorage.GlobalManager {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.globalBase
}

func (m *Module) baseSpaceManager(ctx context.Context, spaceID string) (inferencestorage.SpaceManager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return nil, fmt.Errorf("%w: spaceID is required", inferencestorage.ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if mgr, ok := m.spaces[spaceID]; ok {
		if wrapped, ok := mgr.(*walSpaceManager); ok {
			return wrapped.inner, nil
		}
		return mgr, nil
	}
	if strings.TrimSpace(m.dataDir) == "" {
		return nil, fmt.Errorf("inference module is not initialized")
	}
	mgr := inferencestorage.NewEncryptedSpaceManager(m.encryption)
	if err := mgr.Init(ctx, m.spaceInferenceDir(spaceID), spaceID); err != nil {
		return nil, err
	}
	if m.useMutationWrappers {
		m.spaces[spaceID] = &walSpaceManager{inner: mgr, module: m, spaceID: spaceID}
	} else {
		m.spaces[spaceID] = mgr
	}
	return mgr, nil
}

func (m *Module) SpaceManager(ctx context.Context, spaceID string) (inferencestorage.SpaceManager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	spaceID = strings.TrimSpace(spaceID)
	if spaceID == "" {
		return nil, fmt.Errorf("%w: spaceID is required", inferencestorage.ErrInvalidInput)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if mgr, ok := m.spaces[spaceID]; ok {
		return mgr, nil
	}
	if strings.TrimSpace(m.dataDir) == "" {
		return nil, fmt.Errorf("inference module is not initialized")
	}
	mgr := inferencestorage.NewEncryptedSpaceManager(m.encryption)
	location := m.spaceInferenceDir(spaceID)
	if err := mgr.Init(ctx, location, spaceID); err != nil {
		return nil, err
	}
	var exposed inferencestorage.SpaceManager = mgr
	if m.useMutationWrappers {
		exposed = &walSpaceManager{inner: mgr, module: m, spaceID: spaceID}
	}
	m.spaces[spaceID] = exposed
	return exposed, nil
}

func (m *Module) spaceInferenceDir(spaceID string) string {
	return filepath.Join(m.dataDir, "graphs", strings.TrimSpace(spaceID), "inference")
}

func (m *Module) ReloadAfterSnapshot(ctx context.Context) error {
	global := inferencestorage.NewEncryptedGlobalManager(m.encryption)
	if err := global.Init(ctx, filepath.Join(m.dataDir, "meta", "inference_runtime")); err != nil {
		return err
	}
	if err := m.initInferenceControlPlane(ctx, m.dataDir, m.encryption); err != nil {
		return err
	}
	usage := inferencestorage.NewEncryptedUsageLedger(m.encryption)
	if err := usage.Init(ctx, filepath.Join(m.dataDir, "meta", "inference_runtime", "accounting")); err != nil {
		return err
	}
	m.mu.Lock()
	m.globalBase = global
	m.usageBase = usage
	if m.useMutationWrappers {
		m.global = &walGlobalManager{inner: global, module: m}
		m.usage = &walUsageLedger{inner: usage, module: m}
	} else {
		m.global = global
		m.usage = usage
	}
	m.spaces = map[string]inferencestorage.SpaceManager{}
	m.mu.Unlock()
	m.budgetMu.Lock()
	m.budgetPersistenceErr = nil
	m.budgetMu.Unlock()
	return nil
}

func (m *Module) Status(ctx context.Context) mycelruntime.ServiceStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return mycelruntime.ServiceStatus{Name: ModuleName, State: "ready", Started: !m.startedAt.IsZero(), StartedAt: m.startedAt}
}
