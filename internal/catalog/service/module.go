package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/filestore"
	"github.com/myceldb/mycel/internal/fsperm"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	runtime "github.com/myceldb/mycel/internal/runtime"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	ModuleName                                  = "catalog"
	recordTypeEmbeddingCatalogV1 wal.RecordType = "catalog.embedding-type.v1"
	catalogStateVersion                         = 1
	maxEmbeddingDimensions                      = 8192
)

var (
	builtinTypeNamespace      = uuid.MustParse("cbdaffad-baf6-5eb8-a12d-a092dd445ca9")
	catalogTypeNamespace      = uuid.MustParse("78a2681c-87e7-59be-85e0-69e4fb62616d")
	usageClaimNamespace       = uuid.MustParse("6d7a8dd7-8318-5b23-84c4-33f1a8dba1bc")
	catalogOperationNamespace = uuid.MustParse("6ffcad88-2be2-5967-a419-118857b97ac3")
)

type state struct {
	Version         uint32                                              `json:"version"`
	Revision        uint64                                              `json:"revision"`
	Types           map[model.EmbeddingTypeID]model.EmbeddingType       `json:"types"`
	Claims          map[model.UsageClaimID]model.UsageClaim             `json:"claims"`
	Operations      map[model.CatalogOperationID]model.CatalogOperation `json:"operations,omitempty"`
	AppliedCommands map[string]string                                   `json:"applied_commands"`
}

type mutationKind string

const (
	mutationCreateType       mutationKind = "create_type"
	mutationUpdateMetadata   mutationKind = "update_metadata"
	mutationDeprecateType    mutationKind = "deprecate_type"
	mutationReactivateType   mutationKind = "reactivate_type"
	mutationRetireType       mutationKind = "retire_type"
	mutationDeleteType       mutationKind = "delete_type"
	mutationReserveClaim     mutationKind = "reserve_claim"
	mutationBindClaim        mutationKind = "bind_claim"
	mutationReleaseClaim     mutationKind = "release_claim"
	mutationReconcileClaim   mutationKind = "reconcile_claim"
	mutationMarkUnresolved   mutationKind = "mark_unresolved"
	mutationAcknowledgeFence mutationKind = "acknowledge_fence"
)

type mutation struct {
	Version        uint32                `json:"version"`
	Kind           mutationKind          `json:"kind"`
	CommandID      string                `json:"command_id"`
	At             time.Time             `json:"at"`
	Type           *model.EmbeddingType  `json:"type,omitempty"`
	TypeID         model.EmbeddingTypeID `json:"type_id,omitempty"`
	DisplayName    string                `json:"display_name,omitempty"`
	Description    string                `json:"description,omitempty"`
	Labels         map[string]string     `json:"labels,omitempty"`
	ExpectedETag   string                `json:"expected_etag,omitempty"`
	Reason         string                `json:"reason,omitempty"`
	Claim          *model.UsageClaim     `json:"claim,omitempty"`
	ClaimID        model.UsageClaimID    `json:"claim_id,omitempty"`
	ClaimState     model.ClaimState      `json:"claim_state,omitempty"`
	PartitionFence uint64                `json:"partition_fence,omitempty"`
}

type CreateEmbeddingTypeInput struct {
	ID                model.EmbeddingTypeID
	Key               string
	DisplayName       string
	Description       string
	SpaceID           string
	Dimensions        uint32
	NumericalContract model.NumericalContract
	Labels            map[string]string
	IdempotencyKey    string
}

type UpdateEmbeddingTypeMetadataInput struct {
	ID             model.EmbeddingTypeID
	DisplayName    string
	Description    string
	Labels         map[string]string
	ExpectedETag   string
	IdempotencyKey string
}

type ReserveUsageClaimInput struct {
	ID                model.UsageClaimID
	EmbeddingTypeID   model.EmbeddingTypeID
	OwnerPartitionID  string
	Root              model.ResourceIdentity
	RootClass         model.ClaimRootClass
	OperationIdentity string
}

// ReadForwarder routes catalog reads that arrive on a non-System-leader node
// to the System leader. It is an explicit cross-group bridge, not a
// follower-local fallback.
type ReadForwarder interface {
	ForwardEmbeddingTypeRead(context.Context, model.EmbeddingTypeID) (model.EmbeddingType, error)
	ForwardUsageClaimRead(context.Context, model.UsageClaimID) (model.UsageClaim, error)
	ForwardUsageClaimsRead(context.Context, model.EmbeddingTypeID) ([]model.UsageClaim, error)
}

// UsageClaimReconciliationCandidate is locally applied system-Raft evidence
// consumed only by root-authority leaders. The subsequent global mutation
// revalidates lifecycle, fingerprint, and claim-state constraints in system
// Raft; callers must not expose this replica-local view as a client read.
type UsageClaimReconciliationCandidate struct {
	EmbeddingType model.EmbeddingType
	Claim         model.UsageClaim
}

type Module struct {
	mu            sync.RWMutex
	applyMu       sync.Mutex
	dataDir       string
	path          string
	encryption    *encryption.Service
	state         state
	raftGroups    *consensus.MultiGroup
	writeAllowed  func() error
	readForwarder ReadForwarder
}

func NewModule() *Module { return &Module{} }

func (m *Module) Name() string { return ModuleName }

func (m *Module) Init(ctx context.Context, host runtime.Host) runtime.InitResult {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dataDir = host.DataDir()
	m.path = filepath.Join(host.DataDir(), "meta", "catalog", "embedding_types.json")
	if provider, ok := host.(runtime.EncryptionProvider); ok {
		m.encryption = provider.EncryptionService()
	}
	m.writeAllowed = func() error { return nil }
	if gate, ok := host.(runtime.LocalWriteGate); ok {
		m.writeAllowed = gate.RequireLocalWriteAllowed
	}
	loaded, err := m.loadState(ctx)
	if err != nil {
		return runtime.Abort(ModuleName, "store", "failed to open embedding catalog", err)
	}
	m.state = loaded
	return runtime.OK(ModuleName)
}

func (m *Module) EnableExperimentalRaft(groups *consensus.MultiGroup) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raftGroups = groups
}

func (m *Module) WithReadForwarder(forwarder ReadForwarder) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readForwarder = forwarder
}

func (m *Module) readForwarderForReplica() ReadForwarder {
	m.mu.RLock()
	groups, forwarder := m.raftGroups, m.readForwarder
	m.mu.RUnlock()
	if groups == nil || forwarder == nil {
		return nil
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 || group.Leader() == groups.NodeID() {
		return nil
	}
	return forwarder
}

func (m *Module) EnsureLinearizableRead(ctx context.Context) error {
	m.mu.RLock()
	groups := m.raftGroups
	m.mu.RUnlock()
	if groups == nil {
		return nil
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 {
		return status.Error(codes.Unavailable, "embedding catalog system group is unavailable")
	}
	if _, err := group.LinearizableRead(ctx); err != nil {
		return status.Error(codes.Unavailable, "embedding catalog linearizable read is unavailable")
	}
	return nil
}

func (m *Module) CreateEmbeddingType(ctx context.Context, input CreateEmbeddingTypeInput) (model.EmbeddingType, error) {
	now := time.Now().UTC()
	if input.ID == "" {
		if key := strings.TrimSpace(input.IdempotencyKey); key != "" {
			input.ID = model.EmbeddingTypeID(uuid.NewSHA1(catalogTypeNamespace, []byte(key)).String())
		} else {
			input.ID = model.EmbeddingTypeID(uuid.NewString())
		}
	}
	item := model.EmbeddingType{ID: input.ID, Key: strings.TrimSpace(input.Key), DisplayName: strings.TrimSpace(input.DisplayName), Description: strings.TrimSpace(input.Description), SpaceID: strings.TrimSpace(input.SpaceID), Dimensions: input.Dimensions, NumericalContract: input.NumericalContract, Labels: cloneLabels(input.Labels), Lifecycle: model.LifecycleActive, CreatedAt: now, UpdatedAt: now}
	if err := validateEmbeddingType(item); err != nil {
		return model.EmbeddingType{}, err
	}
	item.StructuralFingerprint = structuralFingerprint(item)
	item.ETag = typeETag(item)
	commandID := commandIdentity(mutationCreateType, input.IdempotencyKey)
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationCreateType, CommandID: commandID, At: now, Type: &item}); err != nil {
		return model.EmbeddingType{}, err
	}
	return m.GetEmbeddingType(ctx, item.ID)
}

func (m *Module) GetEmbeddingType(ctx context.Context, id model.EmbeddingTypeID) (model.EmbeddingType, error) {
	if err := ctx.Err(); err != nil {
		return model.EmbeddingType{}, err
	}
	if forwarder := m.readForwarderForReplica(); forwarder != nil {
		if inferenceruntime.IsManagedQueryContext(ctx) {
			if queryForwarder, ok := forwarder.(interface {
				ForwardManagedQueryEmbeddingTypeRead(context.Context, model.EmbeddingTypeID) (model.EmbeddingType, error)
			}); ok {
				return queryForwarder.ForwardManagedQueryEmbeddingTypeRead(ctx, id)
			}
		}
		return forwarder.ForwardEmbeddingTypeRead(ctx, id)
	}
	if err := m.EnsureLinearizableRead(ctx); err != nil {
		return model.EmbeddingType{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	item, ok := m.state.Types[id]
	if !ok {
		return model.EmbeddingType{}, status.Error(codes.NotFound, "embedding type not found")
	}
	return cloneType(item), nil
}

func (m *Module) ListEmbeddingTypes(ctx context.Context, includeDeleted bool) ([]model.EmbeddingType, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := m.EnsureLinearizableRead(ctx); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	items := make([]model.EmbeddingType, 0, len(m.state.Types))
	for _, item := range m.state.Types {
		if !includeDeleted && item.Lifecycle == model.LifecycleDeleted {
			continue
		}
		items = append(items, cloneType(item))
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

// ListUsageClaimReconciliationCandidates intentionally avoids a leader-only
// system ReadIndex. Every node receives the same system-Raft state, while only
// the node that can establish the authoritative root's linearizable barrier is
// allowed to act on a candidate. This lets partition-owned schema roots
// reconcile when system and partition leaders are on different nodes.
func (m *Module) ListUsageClaimReconciliationCandidates(ctx context.Context) ([]UsageClaimReconciliationCandidate, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	items := make([]UsageClaimReconciliationCandidate, 0, len(m.state.Claims))
	for _, claim := range m.state.Claims {
		typeItem, ok := m.state.Types[claim.EmbeddingTypeID]
		if !ok {
			continue
		}
		items = append(items, UsageClaimReconciliationCandidate{EmbeddingType: cloneType(typeItem), Claim: claim})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Claim.ID < items[j].Claim.ID })
	return items, nil
}

func (m *Module) UpdateEmbeddingTypeMetadata(ctx context.Context, input UpdateEmbeddingTypeMetadataInput) (model.EmbeddingType, error) {
	if strings.TrimSpace(input.DisplayName) == "" {
		return model.EmbeddingType{}, status.Error(codes.InvalidArgument, "display name is required")
	}
	commandID := commandIdentity(mutationUpdateMetadata, input.IdempotencyKey)
	err := m.submit(ctx, mutation{Version: 1, Kind: mutationUpdateMetadata, CommandID: commandID, At: time.Now().UTC(), TypeID: input.ID, DisplayName: strings.TrimSpace(input.DisplayName), Description: strings.TrimSpace(input.Description), Labels: cloneLabels(input.Labels), ExpectedETag: strings.TrimSpace(input.ExpectedETag)})
	if err != nil {
		return model.EmbeddingType{}, err
	}
	return m.GetEmbeddingType(ctx, input.ID)
}

func (m *Module) DeprecateEmbeddingType(ctx context.Context, id model.EmbeddingTypeID, expectedETag, reason, idempotencyKey string) (model.EmbeddingType, error) {
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationDeprecateType, CommandID: commandIdentity(mutationDeprecateType, idempotencyKey), At: time.Now().UTC(), TypeID: id, ExpectedETag: expectedETag, Reason: strings.TrimSpace(reason)}); err != nil {
		return model.EmbeddingType{}, err
	}
	return m.GetEmbeddingType(ctx, id)
}

func (m *Module) ReactivateEmbeddingType(ctx context.Context, id model.EmbeddingTypeID, expectedETag, idempotencyKey string) (model.EmbeddingType, error) {
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationReactivateType, CommandID: commandIdentity(mutationReactivateType, idempotencyKey), At: time.Now().UTC(), TypeID: id, ExpectedETag: expectedETag}); err != nil {
		return model.EmbeddingType{}, err
	}
	return m.GetEmbeddingType(ctx, id)
}

func (m *Module) RequestRetireEmbeddingType(ctx context.Context, id model.EmbeddingTypeID, expectedETag, idempotencyKey string) (model.EmbeddingType, model.CatalogOperation, error) {
	commandID := commandIdentity(mutationRetireType, idempotencyKey)
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationRetireType, CommandID: commandID, At: time.Now().UTC(), TypeID: id, ExpectedETag: expectedETag}); err != nil {
		return model.EmbeddingType{}, model.CatalogOperation{}, err
	}
	item, err := m.GetEmbeddingType(ctx, id)
	if err != nil {
		return model.EmbeddingType{}, model.CatalogOperation{}, err
	}
	operation, err := m.GetCatalogOperation(ctx, catalogOperationID(mutationRetireType, commandID, id))
	if err != nil {
		return model.EmbeddingType{}, model.CatalogOperation{}, err
	}
	return item, operation, nil
}

func (m *Module) RetireEmbeddingType(ctx context.Context, id model.EmbeddingTypeID, expectedETag, idempotencyKey string) (model.EmbeddingType, error) {
	item, _, err := m.RequestRetireEmbeddingType(ctx, id, expectedETag, idempotencyKey)
	return item, err
}

func (m *Module) DeleteEmbeddingType(ctx context.Context, id model.EmbeddingTypeID, expectedETag, idempotencyKey string) (model.EmbeddingType, error) {
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationDeleteType, CommandID: commandIdentity(mutationDeleteType, idempotencyKey), At: time.Now().UTC(), TypeID: id, ExpectedETag: expectedETag}); err != nil {
		return model.EmbeddingType{}, err
	}
	return m.GetEmbeddingType(ctx, id)
}

func (m *Module) ReserveUsageClaim(ctx context.Context, input ReserveUsageClaimInput) (model.UsageClaim, error) {
	now := time.Now().UTC()
	if input.ID == "" {
		if identity := strings.TrimSpace(input.OperationIdentity); identity != "" {
			input.ID = model.UsageClaimID(uuid.NewSHA1(usageClaimNamespace, []byte(identity)).String())
		} else {
			input.ID = model.UsageClaimID(uuid.NewString())
		}
	}
	item, err := m.GetEmbeddingType(ctx, input.EmbeddingTypeID)
	if err != nil {
		return model.UsageClaim{}, err
	}
	claim := model.UsageClaim{ID: input.ID, EmbeddingTypeID: input.EmbeddingTypeID, EmbeddingTypeFingerprint: item.StructuralFingerprint, OwnerPartitionID: strings.TrimSpace(input.OwnerPartitionID), Root: input.Root, RootClass: input.RootClass, State: model.ClaimReserved, OperationIdentity: strings.TrimSpace(input.OperationIdentity), CreatedAt: now, UpdatedAt: now}
	if err := validateClaim(claim); err != nil {
		return model.UsageClaim{}, err
	}
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationReserveClaim, CommandID: commandIdentity(mutationReserveClaim, input.OperationIdentity), At: now, Claim: &claim}); err != nil {
		return model.UsageClaim{}, err
	}
	return m.GetUsageClaim(ctx, claim.ID)
}

func (m *Module) BindUsageClaim(ctx context.Context, id model.UsageClaimID, operationIdentity string) (model.UsageClaim, error) {
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationBindClaim, CommandID: commandIdentity(mutationBindClaim, operationIdentity), At: time.Now().UTC(), ClaimID: id}); err != nil {
		return model.UsageClaim{}, err
	}
	return m.GetUsageClaim(ctx, id)
}

func (m *Module) ReleaseUsageClaim(ctx context.Context, id model.UsageClaimID, operationIdentity string) (model.UsageClaim, error) {
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationReleaseClaim, CommandID: commandIdentity(mutationReleaseClaim, operationIdentity), At: time.Now().UTC(), ClaimID: id}); err != nil {
		return model.UsageClaim{}, err
	}
	return m.GetUsageClaim(ctx, id)
}

func (m *Module) ReconcileUsageClaim(ctx context.Context, id model.UsageClaimID, target model.ClaimState, reason, operationIdentity string) (model.UsageClaim, error) {
	switch target {
	case model.ClaimBound, model.ClaimReleased, model.ClaimUnresolved:
	default:
		return model.UsageClaim{}, status.Error(codes.InvalidArgument, "usage claim reconciliation target is invalid")
	}
	if target == model.ClaimUnresolved && strings.TrimSpace(reason) == "" {
		return model.UsageClaim{}, status.Error(codes.InvalidArgument, "unresolved usage claim reconciliation requires a diagnostic")
	}
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationReconcileClaim, CommandID: commandIdentity(mutationReconcileClaim, operationIdentity), At: time.Now().UTC(), ClaimID: id, ClaimState: target, Reason: strings.TrimSpace(reason)}); err != nil {
		return model.UsageClaim{}, err
	}
	return m.GetUsageClaim(ctx, id)
}

func (m *Module) MarkUsageClaimUnresolved(ctx context.Context, id model.UsageClaimID, reason, operationIdentity string) (model.UsageClaim, error) {
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationMarkUnresolved, CommandID: commandIdentity(mutationMarkUnresolved, operationIdentity), At: time.Now().UTC(), ClaimID: id, Reason: strings.TrimSpace(reason)}); err != nil {
		return model.UsageClaim{}, err
	}
	return m.GetUsageClaim(ctx, id)
}

func (m *Module) AcknowledgeRetirementFence(ctx context.Context, id model.UsageClaimID, fence uint64, operationIdentity string) (model.UsageClaim, error) {
	if fence == 0 {
		return model.UsageClaim{}, status.Error(codes.InvalidArgument, "partition fence is required")
	}
	if err := m.submit(ctx, mutation{Version: 1, Kind: mutationAcknowledgeFence, CommandID: commandIdentity(mutationAcknowledgeFence, operationIdentity), At: time.Now().UTC(), ClaimID: id, PartitionFence: fence}); err != nil {
		return model.UsageClaim{}, err
	}
	return m.GetUsageClaim(ctx, id)
}

func (m *Module) GetCatalogOperation(ctx context.Context, id model.CatalogOperationID) (model.CatalogOperation, error) {
	if err := ctx.Err(); err != nil {
		return model.CatalogOperation{}, err
	}
	if err := m.EnsureLinearizableRead(ctx); err != nil {
		return model.CatalogOperation{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	operation, ok := m.state.Operations[id]
	if !ok {
		return model.CatalogOperation{}, status.Error(codes.NotFound, "embedding catalog operation not found")
	}
	return operation, nil
}

func (m *Module) GetUsageClaim(ctx context.Context, id model.UsageClaimID) (model.UsageClaim, error) {
	if err := ctx.Err(); err != nil {
		return model.UsageClaim{}, err
	}
	if forwarder := m.readForwarderForReplica(); forwarder != nil {
		return forwarder.ForwardUsageClaimRead(ctx, id)
	}
	if err := m.EnsureLinearizableRead(ctx); err != nil {
		return model.UsageClaim{}, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	claim, ok := m.state.Claims[id]
	if !ok {
		return model.UsageClaim{}, status.Error(codes.NotFound, "embedding type usage claim not found")
	}
	return claim, nil
}

// ListUsageClaimsForRead is the public, leader-routed counterpart to the
// leader-only ListUsageClaims primitive. The caller must perform public
// authorization before using this cross-node bridge.
func (m *Module) ListUsageClaimsForRead(ctx context.Context, typeID model.EmbeddingTypeID) ([]model.UsageClaim, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if forwarder := m.readForwarderForReplica(); forwarder != nil {
		return forwarder.ForwardUsageClaimsRead(ctx, typeID)
	}
	return m.ListUsageClaims(ctx, typeID)
}

func (m *Module) ListUsageClaims(ctx context.Context, typeID model.EmbeddingTypeID) ([]model.UsageClaim, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := m.EnsureLinearizableRead(ctx); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	claims := make([]model.UsageClaim, 0)
	for _, claim := range m.state.Claims {
		if typeID != "" && claim.EmbeddingTypeID != typeID {
			continue
		}
		claims = append(claims, claim)
	}
	sort.Slice(claims, func(i, j int) bool { return claims[i].ID < claims[j].ID })
	return claims, nil
}

// SeedBuiltinsBootstrap runs the idempotent seed migration before the catalog
// Raft executor is exposed. It still uses the normal catalog registration path;
// only the daemon startup local-write gate is bypassed for this deterministic
// migration.
func (m *Module) SeedBuiltinsBootstrap(ctx context.Context) error {
	m.mu.Lock()
	previous := m.writeAllowed
	m.writeAllowed = nil
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.writeAllowed = previous
		m.mu.Unlock()
	}()
	return m.SeedBuiltins(ctx)
}

func (m *Module) SeedBuiltins(ctx context.Context) error {
	builtins := []struct {
		key, display, space string
		dimensions          uint32
	}{
		{"openai.text-embedding-3-small.v1", "OpenAI text-embedding-3-small", "openai/text-embedding-3-small/v1", 1536},
		{"openai.text-embedding-3-large.v1", "OpenAI text-embedding-3-large", "openai/text-embedding-3-large/v1", 3072},
		{"ollama.nomic-embed-text.v1", "Ollama nomic-embed-text", "ollama/nomic-embed-text/v1", 768},
	}
	for _, seed := range builtins {
		id := model.EmbeddingTypeID(uuid.NewSHA1(builtinTypeNamespace, []byte(seed.key)).String())
		_, err := m.CreateEmbeddingType(ctx, CreateEmbeddingTypeInput{ID: id, Key: seed.key, DisplayName: seed.display, SpaceID: seed.space, Dimensions: seed.dimensions, NumericalContract: model.NumericalContract{ComponentFormat: model.ComponentFloat32, Metric: model.MetricCosine, Normalization: model.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, Labels: map[string]string{"myceldb.io/seed": "embedding-catalog-v1"}, IdempotencyKey: "seed:" + seed.key})
		if err == nil {
			continue
		}
		if status.Code(err) != codes.AlreadyExists {
			return err
		}
		existing, getErr := m.GetEmbeddingType(ctx, id)
		if getErr != nil {
			return err
		}
		candidate := model.EmbeddingType{ID: id, Key: seed.key, DisplayName: seed.display, SpaceID: seed.space, Dimensions: seed.dimensions, NumericalContract: model.NumericalContract{ComponentFormat: model.ComponentFloat32, Metric: model.MetricCosine, Normalization: model.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}}
		if existing.StructuralFingerprint != structuralFingerprint(candidate) {
			return status.Errorf(codes.FailedPrecondition, "built-in embedding type %s conflicts with existing structure", seed.key)
		}
	}
	return nil
}

func (m *Module) submit(ctx context.Context, cmd mutation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(cmd.CommandID) == "" {
		cmd.CommandID = string(cmd.Kind) + ":" + uuid.NewString()
	}
	payload, err := json.Marshal(cmd)
	if err != nil {
		return err
	}
	m.mu.RLock()
	groups := m.raftGroups
	writeAllowed := m.writeAllowed
	m.mu.RUnlock()
	if groups != nil {
		group, ok := groups.Group(consensus.SystemGroupID)
		if !ok || group == nil || group.Leader() == 0 {
			return status.Error(codes.Unavailable, "embedding catalog system group is unavailable")
		}
		raftCommand := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeEmbeddingCatalogV1, payload, cmd.CommandID)
		if _, err := group.Propose(ctx, raftCommand); err != nil {
			return err
		}
		return nil
	}
	if writeAllowed != nil {
		if err := writeAllowed(); err != nil {
			return err
		}
	}
	return m.applyMutation(ctx, cmd)
}

func (m *Module) applyMutation(ctx context.Context, cmd mutation) error {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	if cmd.Version != 1 {
		return status.Errorf(codes.FailedPrecondition, "unsupported embedding catalog mutation version %d", cmd.Version)
	}
	if strings.TrimSpace(cmd.CommandID) == "" || cmd.At.IsZero() {
		return status.Error(codes.InvalidArgument, "embedding catalog command identity and timestamp are required")
	}
	digest := mutationDigest(cmd)
	m.mu.RLock()
	current := cloneState(m.state)
	m.mu.RUnlock()
	if appliedDigest, ok := current.AppliedCommands[cmd.CommandID]; ok {
		if appliedDigest != digest {
			return status.Error(codes.AlreadyExists, "embedding catalog idempotency key was reused with a different mutation")
		}
		return nil
	}
	nextRevision := current.Revision + 1
	if err := applyToState(&current, cmd, nextRevision); err != nil {
		return err
	}
	current.Revision = nextRevision
	current.AppliedCommands[cmd.CommandID] = digest
	if err := m.persistState(ctx, current); err != nil {
		return err
	}
	m.mu.Lock()
	m.state = current
	m.mu.Unlock()
	return nil
}

func applyToState(s *state, cmd mutation, nextRevision uint64) error {
	switch cmd.Kind {
	case mutationCreateType:
		if cmd.Type == nil {
			return status.Error(codes.InvalidArgument, "embedding type payload is required")
		}
		item := cloneType(*cmd.Type)
		if err := validateEmbeddingType(item); err != nil {
			return err
		}
		if existing, ok := s.Types[item.ID]; ok {
			if existing.StructuralFingerprint == item.StructuralFingerprint && existing.Key == item.Key {
				return status.Error(codes.AlreadyExists, "embedding type already exists")
			}
			return status.Error(codes.AlreadyExists, "embedding type identity conflicts with existing structure")
		}
		for _, existing := range s.Types {
			if normalizeKey(existing.Key) == normalizeKey(item.Key) {
				return status.Error(codes.AlreadyExists, "embedding type key already exists")
			}
		}
		item.StructuralFingerprint = structuralFingerprint(item)
		item.ETag = typeETag(item)
		s.Types[item.ID] = item
	case mutationUpdateMetadata:
		item, err := mutableType(s, cmd.TypeID, cmd.ExpectedETag)
		if err != nil {
			return err
		}
		item.DisplayName = strings.TrimSpace(cmd.DisplayName)
		item.Description = strings.TrimSpace(cmd.Description)
		item.Labels = cloneLabels(cmd.Labels)
		item.UpdatedAt = cmd.At
		item.ETag = typeETag(item)
		s.Types[item.ID] = item
	case mutationDeprecateType:
		item, err := mutableType(s, cmd.TypeID, cmd.ExpectedETag)
		if err != nil {
			return err
		}
		if item.Lifecycle != model.LifecycleActive {
			return status.Error(codes.FailedPrecondition, "only active embedding types may be deprecated")
		}
		item.Lifecycle = model.LifecycleDeprecated
		item.UpdatedAt = cmd.At
		item.ETag = typeETag(item)
		s.Types[item.ID] = item
	case mutationReactivateType:
		item, err := mutableType(s, cmd.TypeID, cmd.ExpectedETag)
		if err != nil {
			return err
		}
		if item.Lifecycle != model.LifecycleDeprecated {
			return status.Error(codes.FailedPrecondition, "only deprecated embedding types may be reactivated")
		}
		if hasPendingRetirement(s, item.ID) {
			return status.Error(codes.FailedPrecondition, "embedding type has a pending retirement operation")
		}
		item.Lifecycle = model.LifecycleActive
		item.UpdatedAt = cmd.At
		item.ETag = typeETag(item)
		s.Types[item.ID] = item
	case mutationRetireType:
		item, err := mutableType(s, cmd.TypeID, cmd.ExpectedETag)
		if err != nil {
			return err
		}
		if item.Lifecycle != model.LifecycleDeprecated {
			return status.Error(codes.FailedPrecondition, "only deprecated embedding types may be retired")
		}
		if hasPendingRetirement(s, item.ID) {
			return status.Error(codes.AlreadyExists, "embedding type retirement is already in progress")
		}
		operationID := catalogOperationID(mutationRetireType, cmd.CommandID, item.ID)
		s.Operations[operationID] = model.CatalogOperation{
			ID:                    operationID,
			OperationType:         "embedding_type.retire",
			Target:                model.ResourceIdentity{ResourceType: "embedding_type", ResourceID: string(item.ID)},
			State:                 model.CatalogOperationWaitingForConfirmation,
			LogicalIntentRevision: nextRevision,
			LastUpdateRevision:    nextRevision,
			EventSequence:         1,
			Diagnostic:            "waiting for partition retirement acknowledgements",
			CreateTime:            cmd.At,
			UpdateTime:            cmd.At,
		}
	case mutationDeleteType:
		item, err := mutableType(s, cmd.TypeID, cmd.ExpectedETag)
		if err != nil {
			return err
		}
		if item.Lifecycle != model.LifecycleRetired {
			return status.Error(codes.FailedPrecondition, "only retired embedding types may be deleted")
		}
		for _, claim := range s.Claims {
			if claim.EmbeddingTypeID == item.ID && claim.State != model.ClaimReleased {
				return status.Error(codes.FailedPrecondition, "embedding type deletion requires zero live or unresolved usage claims")
			}
		}
		item.Lifecycle = model.LifecycleDeleted
		item.UpdatedAt = cmd.At
		item.DeletedAt = cmd.At
		item.ETag = typeETag(item)
		s.Types[item.ID] = item
	case mutationReserveClaim:
		if cmd.Claim == nil {
			return status.Error(codes.InvalidArgument, "usage claim payload is required")
		}
		claim := *cmd.Claim
		if err := validateClaim(claim); err != nil {
			return err
		}
		item, ok := s.Types[claim.EmbeddingTypeID]
		if !ok {
			return status.Error(codes.NotFound, "embedding type not found")
		}
		if item.Lifecycle != model.LifecycleActive {
			return status.Error(codes.FailedPrecondition, "new usage claims require an active embedding type")
		}
		if item.StructuralFingerprint != claim.EmbeddingTypeFingerprint {
			return status.Error(codes.FailedPrecondition, "embedding type structural fingerprint changed")
		}
		for _, existing := range s.Claims {
			if existing.OperationIdentity == claim.OperationIdentity {
				if existing.EmbeddingTypeID == claim.EmbeddingTypeID && existing.Root == claim.Root && existing.OwnerPartitionID == claim.OwnerPartitionID {
					return nil
				}
				return status.Error(codes.AlreadyExists, "usage claim operation identity conflicts with another root")
			}
		}
		if _, ok := s.Claims[claim.ID]; ok {
			return status.Error(codes.AlreadyExists, "embedding type usage claim already exists")
		}
		s.Claims[claim.ID] = claim
	case mutationBindClaim:
		claim, err := mutableClaim(s, cmd.ClaimID)
		if err != nil {
			return err
		}
		if claim.State == model.ClaimBound {
			return nil
		}
		if claim.State != model.ClaimReserved {
			return status.Error(codes.FailedPrecondition, "only reserved usage claims may be bound")
		}
		claim.State = model.ClaimBound
		claim.BoundAt = cmd.At
		claim.UpdatedAt = cmd.At
		s.Claims[claim.ID] = claim
	case mutationReleaseClaim:
		claim, err := mutableClaim(s, cmd.ClaimID)
		if err != nil {
			return err
		}
		if claim.State == model.ClaimReleased {
			return nil
		}
		claim.State = model.ClaimReleased
		claim.ReleasedAt = cmd.At
		claim.UpdatedAt = cmd.At
		s.Claims[claim.ID] = claim
	case mutationReconcileClaim:
		claim, err := mutableClaim(s, cmd.ClaimID)
		if err != nil {
			return err
		}
		switch cmd.ClaimState {
		case model.ClaimBound:
			item, ok := s.Types[claim.EmbeddingTypeID]
			if !ok || item.StructuralFingerprint != claim.EmbeddingTypeFingerprint {
				return status.Error(codes.FailedPrecondition, "usage claim embedding type contract is unavailable")
			}
			if item.Lifecycle != model.LifecycleActive && item.Lifecycle != model.LifecycleDeprecated {
				return status.Error(codes.FailedPrecondition, "usage claim cannot be rebound after embedding type retirement")
			}
			if claim.State == model.ClaimReleased {
				return status.Error(codes.FailedPrecondition, "released usage claims cannot be rebound")
			}
			claim.State = model.ClaimBound
			if claim.BoundAt.IsZero() {
				claim.BoundAt = cmd.At
			}
			claim.ReleasedAt = time.Time{}
			claim.Diagnostic = ""
			claim.PartitionFence = 0
			claim.RetirementAcknowledged = false
		case model.ClaimReleased:
			claim.State = model.ClaimReleased
			if claim.ReleasedAt.IsZero() {
				claim.ReleasedAt = cmd.At
			}
			claim.Diagnostic = ""
		case model.ClaimUnresolved:
			if strings.TrimSpace(cmd.Reason) == "" {
				return status.Error(codes.InvalidArgument, "unresolved usage claim reconciliation requires a diagnostic")
			}
			claim.State = model.ClaimUnresolved
			claim.Diagnostic = strings.TrimSpace(cmd.Reason)
			claim.RetirementAcknowledged = false
		default:
			return status.Error(codes.InvalidArgument, "usage claim reconciliation target is invalid")
		}
		claim.UpdatedAt = cmd.At
		s.Claims[claim.ID] = claim
	case mutationMarkUnresolved:
		claim, err := mutableClaim(s, cmd.ClaimID)
		if err != nil {
			return err
		}
		if claim.State == model.ClaimReleased {
			return status.Error(codes.FailedPrecondition, "released usage claims cannot become unresolved")
		}
		claim.State = model.ClaimUnresolved
		claim.Diagnostic = cmd.Reason
		claim.UpdatedAt = cmd.At
		s.Claims[claim.ID] = claim
	case mutationAcknowledgeFence:
		claim, err := mutableClaim(s, cmd.ClaimID)
		if err != nil {
			return err
		}
		if claim.State == model.ClaimReleased || claim.State == model.ClaimUnresolved {
			return status.Error(codes.FailedPrecondition, "usage claim cannot acknowledge retirement in its current state")
		}
		if cmd.PartitionFence < claim.PartitionFence {
			return status.Error(codes.FailedPrecondition, "partition fence cannot move backwards")
		}
		claim.PartitionFence = cmd.PartitionFence
		claim.RetirementAcknowledged = true
		claim.UpdatedAt = cmd.At
		s.Claims[claim.ID] = claim
	default:
		return status.Errorf(codes.InvalidArgument, "unsupported embedding catalog mutation %q", cmd.Kind)
	}
	advanceRetirementOperations(s, cmd.At, nextRevision)
	return nil
}

func hasPendingRetirement(s *state, typeID model.EmbeddingTypeID) bool {
	for _, operation := range s.Operations {
		if operation.OperationType == "embedding_type.retire" && operation.Target.ResourceID == string(typeID) && operation.State == model.CatalogOperationWaitingForConfirmation {
			return true
		}
	}
	return false
}

func retirementBlocked(s *state, typeID model.EmbeddingTypeID) bool {
	for _, claim := range s.Claims {
		if claim.EmbeddingTypeID != typeID || claim.State == model.ClaimReleased {
			continue
		}
		if claim.State == model.ClaimUnresolved || !claim.RetirementAcknowledged {
			return true
		}
	}
	return false
}

func advanceRetirementOperations(s *state, at time.Time, revision uint64) {
	for id, operation := range s.Operations {
		if operation.OperationType != "embedding_type.retire" || operation.State != model.CatalogOperationWaitingForConfirmation {
			continue
		}
		typeID := model.EmbeddingTypeID(operation.Target.ResourceID)
		item, ok := s.Types[typeID]
		if !ok || item.Lifecycle != model.LifecycleDeprecated || retirementBlocked(s, typeID) {
			continue
		}
		item.Lifecycle = model.LifecycleRetired
		item.UpdatedAt = at
		item.ETag = typeETag(item)
		s.Types[typeID] = item
		operation.State = model.CatalogOperationSucceeded
		operation.LastUpdateRevision = revision
		operation.EventSequence++
		operation.Diagnostic = ""
		operation.UpdateTime = at
		s.Operations[id] = operation
	}
}

func catalogOperationID(kind mutationKind, commandID string, typeID model.EmbeddingTypeID) model.CatalogOperationID {
	value := strings.Join([]string{string(kind), strings.TrimSpace(commandID), string(typeID)}, "\x00")
	return model.CatalogOperationID(uuid.NewSHA1(catalogOperationNamespace, []byte(value)).String())
}

func mutableType(s *state, id model.EmbeddingTypeID, expectedETag string) (model.EmbeddingType, error) {
	item, ok := s.Types[id]
	if !ok {
		return model.EmbeddingType{}, status.Error(codes.NotFound, "embedding type not found")
	}
	if item.Lifecycle == model.LifecycleDeleted {
		return model.EmbeddingType{}, status.Error(codes.FailedPrecondition, "deleted embedding type tombstones are immutable")
	}
	if expectedETag != "" && item.ETag != expectedETag {
		return model.EmbeddingType{}, status.Error(codes.Aborted, "embedding type etag precondition changed")
	}
	return item, nil
}

func mutableClaim(s *state, id model.UsageClaimID) (model.UsageClaim, error) {
	claim, ok := s.Claims[id]
	if !ok {
		return model.UsageClaim{}, status.Error(codes.NotFound, "embedding type usage claim not found")
	}
	return claim, nil
}

func validateEmbeddingType(item model.EmbeddingType) error {
	if _, err := uuid.Parse(string(item.ID)); err != nil {
		return status.Error(codes.InvalidArgument, "embedding_type_id must be a UUID")
	}
	if strings.TrimSpace(item.Key) == "" || strings.TrimSpace(item.DisplayName) == "" || strings.TrimSpace(item.SpaceID) == "" {
		return status.Error(codes.InvalidArgument, "embedding type key, display name and space_id are required")
	}
	if item.Dimensions == 0 || item.Dimensions > maxEmbeddingDimensions {
		return status.Errorf(codes.InvalidArgument, "embedding type dimensions must be between 1 and %d", maxEmbeddingDimensions)
	}
	if item.NumericalContract.ComponentFormat != model.ComponentFloat32 {
		return status.Error(codes.InvalidArgument, "only FLOAT32 embedding components are supported")
	}
	if !item.NumericalContract.PreserveFiniteSubnormals {
		return status.Error(codes.InvalidArgument, "embedding types must preserve finite Float32 subnormals")
	}
	if !item.NumericalContract.PreserveSignedZeroBytes {
		return status.Error(codes.InvalidArgument, "embedding types must preserve signed-zero bytes")
	}
	switch item.NumericalContract.Metric {
	case model.MetricCosine, model.MetricInnerProduct, model.MetricSquaredL2:
	default:
		return status.Error(codes.InvalidArgument, "embedding metric is required")
	}
	switch item.NumericalContract.Normalization {
	case model.NormalizationNone:
		if item.NumericalContract.UnitL2Tolerance != 0 && item.NumericalContract.UnitL2Tolerance != 1e-4 {
			return status.Error(codes.InvalidArgument, "non-unit embedding types must not change the unit L2 tolerance")
		}
	case model.NormalizationUnitL2:
		if item.NumericalContract.UnitL2Tolerance != 1e-4 {
			return status.Error(codes.InvalidArgument, "UNIT_L2 embedding types require tolerance 1e-4")
		}
	default:
		return status.Error(codes.InvalidArgument, "embedding normalization is required")
	}
	return nil
}

func validateClaim(claim model.UsageClaim) error {
	if _, err := uuid.Parse(string(claim.ID)); err != nil {
		return status.Error(codes.InvalidArgument, "usage_claim_id must be a UUID")
	}
	if claim.EmbeddingTypeID == "" || claim.EmbeddingTypeFingerprint == "" || strings.TrimSpace(claim.OwnerPartitionID) == "" || strings.TrimSpace(claim.OperationIdentity) == "" {
		return status.Error(codes.InvalidArgument, "usage claim type, fingerprint, partition and operation identity are required")
	}
	if strings.TrimSpace(claim.Root.ResourceType) == "" || strings.TrimSpace(claim.Root.ResourceID) == "" {
		return status.Error(codes.InvalidArgument, "usage claim root resource identity is required")
	}
	switch claim.RootClass {
	case model.ClaimRootDefinitionVersion, model.ClaimRootIndexVersion, model.ClaimRootInferenceProfileVersion, model.ClaimRootStandaloneCollection:
	default:
		return status.Error(codes.InvalidArgument, "usage claim root class is required")
	}
	return nil
}

func structuralFingerprint(item model.EmbeddingType) string {
	contract := struct {
		ID                model.EmbeddingTypeID   `json:"id"`
		SpaceID           string                  `json:"space_id"`
		Dimensions        uint32                  `json:"dimensions"`
		NumericalContract model.NumericalContract `json:"numerical_contract"`
	}{item.ID, strings.TrimSpace(item.SpaceID), item.Dimensions, item.NumericalContract}
	return hashJSON(contract)
}

func typeETag(item model.EmbeddingType) string {
	copy := cloneType(item)
	copy.ETag = ""
	return hashJSON(copy)
}

func mutationDigest(cmd mutation) string {
	copy := cmd
	copy.CommandID = ""
	copy.At = time.Time{}
	if copy.Type != nil {
		item := cloneType(*copy.Type)
		item.ETag = ""
		item.CreatedAt = time.Time{}
		item.UpdatedAt = time.Time{}
		item.DeletedAt = time.Time{}
		copy.Type = &item
	}
	if copy.Claim != nil {
		claim := *copy.Claim
		claim.CreatedAt = time.Time{}
		claim.BoundAt = time.Time{}
		claim.ReleasedAt = time.Time{}
		claim.UpdatedAt = time.Time{}
		copy.Claim = &claim
	}
	return hashJSON(copy)
}

func hashJSON(value any) string {
	raw, _ := json.Marshal(value)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func normalizeKey(value string) string { return strings.ToLower(strings.TrimSpace(value)) }

func commandIdentity(kind mutationKind, idempotencyKey string) string {
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if idempotencyKey == "" {
		return string(kind) + ":" + uuid.NewString()
	}
	return string(kind) + ":" + idempotencyKey
}

func cloneLabels(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[strings.TrimSpace(key)] = strings.TrimSpace(value)
	}
	return out
}

func cloneType(item model.EmbeddingType) model.EmbeddingType {
	item.Labels = cloneLabels(item.Labels)
	return item
}

func newState() state {
	return state{Version: catalogStateVersion, Types: map[model.EmbeddingTypeID]model.EmbeddingType{}, Claims: map[model.UsageClaimID]model.UsageClaim{}, Operations: map[model.CatalogOperationID]model.CatalogOperation{}, AppliedCommands: map[string]string{}}
}

func normalizeState(input *state) {
	if input.Types == nil {
		input.Types = map[model.EmbeddingTypeID]model.EmbeddingType{}
	}
	if input.Claims == nil {
		input.Claims = map[model.UsageClaimID]model.UsageClaim{}
	}
	if input.Operations == nil {
		input.Operations = map[model.CatalogOperationID]model.CatalogOperation{}
	}
	if input.AppliedCommands == nil {
		input.AppliedCommands = map[string]string{}
	}
}

func cloneState(input state) state {
	out := newState()
	out.Version = input.Version
	out.Revision = input.Revision
	for id, item := range input.Types {
		out.Types[id] = cloneType(item)
	}
	for id, claim := range input.Claims {
		out.Claims[id] = claim
	}
	for id, operation := range input.Operations {
		out.Operations[id] = operation
	}
	for id, digest := range input.AppliedCommands {
		out.AppliedCommands[id] = digest
	}
	return out
}

func validateState(input state) error {
	if input.Version != catalogStateVersion {
		return fmt.Errorf("unsupported embedding catalog state version %d", input.Version)
	}
	if input.Types == nil || input.Claims == nil || input.Operations == nil || input.AppliedCommands == nil {
		return errors.New("embedding catalog state maps are required")
	}
	for id, item := range input.Types {
		if id != item.ID {
			return fmt.Errorf("embedding type map identity mismatch for %q", id)
		}
		if err := validateEmbeddingType(item); err != nil {
			return fmt.Errorf("validate embedding type %s: %w", id, err)
		}
		if item.StructuralFingerprint != structuralFingerprint(item) || item.ETag != typeETag(item) {
			return fmt.Errorf("embedding type %s fingerprint or etag mismatch", id)
		}
	}
	for id, claim := range input.Claims {
		if id != claim.ID {
			return fmt.Errorf("usage claim map identity mismatch for %q", id)
		}
		if err := validateClaim(claim); err != nil {
			return fmt.Errorf("validate usage claim %s: %w", id, err)
		}
		item, ok := input.Types[claim.EmbeddingTypeID]
		if !ok || item.StructuralFingerprint != claim.EmbeddingTypeFingerprint {
			return fmt.Errorf("usage claim %s references an unknown or incompatible embedding type", id)
		}
	}
	for id, operation := range input.Operations {
		if id != operation.ID {
			return fmt.Errorf("catalog operation map identity mismatch for %q", id)
		}
		if operation.OperationType != "embedding_type.retire" || operation.Target.ResourceType != "embedding_type" || operation.Target.ResourceID == "" {
			return fmt.Errorf("catalog operation %s has an invalid target", id)
		}
		if _, ok := input.Types[model.EmbeddingTypeID(operation.Target.ResourceID)]; !ok {
			return fmt.Errorf("catalog operation %s references an unknown embedding type", id)
		}
		switch operation.State {
		case model.CatalogOperationWaitingForConfirmation, model.CatalogOperationSucceeded, model.CatalogOperationFailed:
		default:
			return fmt.Errorf("catalog operation %s has invalid state %q", id, operation.State)
		}
		if operation.LogicalIntentRevision == 0 || operation.LastUpdateRevision < operation.LogicalIntentRevision || operation.EventSequence == 0 || operation.CreateTime.IsZero() || operation.UpdateTime.IsZero() {
			return fmt.Errorf("catalog operation %s has invalid revision or time metadata", id)
		}
	}
	return nil
}

func (m *Module) loadState(ctx context.Context) (state, error) {
	loaded := newState()
	raw, err := os.ReadFile(m.path)
	if errors.Is(err, os.ErrNotExist) {
		return loaded, nil
	}
	if err != nil {
		return state{}, err
	}
	if m.encryption != nil && m.encryption.Enabled() {
		raw, err = m.encryption.DecryptRecord(ctx, raw, []byte("embedding-catalog-state:v1"))
		if err != nil {
			return state{}, err
		}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return state{}, errors.New("embedding catalog state file is empty")
	}
	if err := json.Unmarshal(raw, &loaded); err != nil {
		return state{}, err
	}
	normalizeState(&loaded)
	if err := validateState(loaded); err != nil {
		return state{}, err
	}
	return loaded, nil
}

func (m *Module) persistState(ctx context.Context, next state) error {
	if err := validateState(next); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(next, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if m.encryption != nil && m.encryption.Enabled() {
		raw, err = m.encryption.EncryptRecord(ctx, raw, []byte("embedding-catalog-state:v1"))
		if err != nil {
			return err
		}
	}
	return filestore.WriteFileAtomic(m.path, raw, fsperm.PrivateFile)
}
