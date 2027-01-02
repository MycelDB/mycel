package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	maintenancescheduler "github.com/myceldb/mycel/internal/maintenance/scheduler"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var retrievalMaintenanceNamespace = uuid.MustParse("12a9b206-041a-50a3-847a-f6d90fa769a8")

type retrievalMaintenanceIndexManager interface {
	GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error)
	ListVersions(context.Context, indexservice.Scope, indexmodel.IndexID, []indexmodel.VersionLifecycle, uint64) ([]indexmodel.Version, uint64, error)
	GetOperation(context.Context, indexservice.Scope, indexmodel.OperationID, uint64) (indexmodel.OperationIntent, uint64, error)
	ListOperations(context.Context, indexservice.Scope, []indexmodel.OperationState, uint64) ([]indexmodel.OperationIntent, uint64, error)
	CreateMaintenanceOperation(context.Context, indexservice.CreateMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error)
	GetMaintenanceOperation(context.Context, indexservice.Scope, indexmodel.OperationID, uint64) (indexmodel.MaintenanceOperation, uint64, error)
	ListMaintenanceOperations(context.Context, indexservice.Scope, uint64) ([]indexmodel.MaintenanceOperation, uint64, error)
	TransitionMaintenanceOperation(context.Context, indexservice.TransitionMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error)
	RetryMaintenanceOperation(context.Context, indexservice.RetryMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error)
}

type retrievalMaintenanceStorage interface {
	Generations(context.Context) ([]indexmodel.Generation, error)
	Deactivate(context.Context, indexmodel.IndexVersionID, indexmodel.IndexPartitionID) (indexmodel.IndexGenerationID, error)
	Retire(context.Context, indexmodel.IndexGenerationID) error
}

type retrievalMaintenanceRevisionSource interface {
	IndexBuildCurrentRevision(context.Context, string, string) (uint64, error)
	CompactEmbeddingVectors(context.Context, string, string) error
}

type retrievalMaintenanceVectorValidator interface {
	ValidateEmbeddingVectors(context.Context, string, string) error
}

type retrievalMaintenanceActivationReadiness interface {
	ReadyForActivation(context.Context, indexservice.Scope, indexmodel.IndexVersionID) (bool, error)
}

type retrievalMaintenanceIndexWorker interface {
	RunScope(context.Context, indexservice.Scope) error
}

type retrievalMaintenanceSchemaWorker interface {
	RunDomain(context.Context, string, string) error
	RunEmbeddingDefinition(context.Context, string, string, string) error
}

type retrievalMaintenanceObserver interface {
	ObserveMaintenanceOperation(operation, outcome string)
}

type localRetrievalMaintenanceOperation struct {
	operation                *commonv1.LongRunningOperation
	digest                   string
	kind                     adminv1.RetrievalMaintenanceKind
	target                   *adminv1.RetrievalMaintenanceTarget
	run                      func(context.Context) error
	cancel                   context.CancelFunc
	sequence                 uint64
	attempt                  uint64
	ownerNodeID              uint64
	ownerTerm                uint64
	ownerEpoch               string
	legacy                   bool
	finishPending            bool
	terminalState            indexmodel.MaintenanceOperationState
	terminalReason           string
	terminalRetryDisposition string
	terminalMetadata         map[string]string
	principal                daemonauth.Principal
}

type RetrievalMaintenanceServiceOption func(*retrievalMaintenanceServiceOptions)

type retrievalMaintenanceServiceOptions struct {
	stateStore        retrievalMaintenanceStateStore
	terminalRetention int
	now               func() time.Time
	observer          retrievalMaintenanceObserver
}

func WithRetrievalMaintenanceStatePath(path string) (RetrievalMaintenanceServiceOption, error) {
	store, err := newRetrievalMaintenanceFileStateStore(path)
	if err != nil {
		return nil, err
	}
	return func(options *retrievalMaintenanceServiceOptions) { options.stateStore = store }, nil
}

func WithRetrievalMaintenanceObserver(observer retrievalMaintenanceObserver) RetrievalMaintenanceServiceOption {
	return func(options *retrievalMaintenanceServiceOptions) { options.observer = observer }
}

type AdminRetrievalMaintenanceService struct {
	adminv1.UnimplementedAdminRetrievalMaintenanceServiceServer
	indexes          retrievalMaintenanceIndexManager
	store            retrievalMaintenanceStorage
	revisions        retrievalMaintenanceRevisionSource
	indexWorker      retrievalMaintenanceIndexWorker
	schemaWorker     retrievalMaintenanceSchemaWorker
	admission        *maintenancescheduler.Scheduler
	spaces           indexDomainAuthorizer
	tokens           *structured.TokenCodec
	stateStore       retrievalMaintenanceStateStore
	retention        int
	now              func() time.Time
	observer         retrievalMaintenanceObserver
	leaderForwarding *indexControlPlaneRaft
	ownerEpoch       string

	mu           sync.Mutex
	transitionMu sync.Mutex
	operations   map[string]*localRetrievalMaintenanceOperation
}

func NewAdminRetrievalMaintenanceService(indexes retrievalMaintenanceIndexManager, store retrievalMaintenanceStorage, revisions retrievalMaintenanceRevisionSource, indexWorker retrievalMaintenanceIndexWorker, schemaWorker retrievalMaintenanceSchemaWorker, admission *maintenancescheduler.Scheduler, spaces indexDomainAuthorizer, tokenKey []byte, serviceOptions ...RetrievalMaintenanceServiceOption) (*AdminRetrievalMaintenanceService, error) {
	if indexes == nil || store == nil || revisions == nil || indexWorker == nil || schemaWorker == nil || admission == nil || spaces == nil {
		return nil, errors.New("retrieval maintenance service dependencies are incomplete")
	}
	tokens, err := structured.NewTokenCodec(tokenKey, "retrieval-maintenance-v1")
	if err != nil {
		return nil, err
	}
	options := retrievalMaintenanceServiceOptions{terminalRetention: 256, now: time.Now}
	for _, apply := range serviceOptions {
		if apply != nil {
			apply(&options)
		}
	}
	if options.terminalRetention <= 0 {
		options.terminalRetention = 256
	}
	if options.now == nil {
		options.now = time.Now
	}
	service := &AdminRetrievalMaintenanceService{indexes: indexes, store: store, revisions: revisions, indexWorker: indexWorker, schemaWorker: schemaWorker, admission: admission, spaces: spaces, tokens: tokens, stateStore: options.stateStore, retention: options.terminalRetention, now: options.now, observer: options.observer, ownerEpoch: uuid.NewString(), operations: map[string]*localRetrievalMaintenanceOperation{}}
	if options.stateStore != nil {
		snapshot, err := options.stateStore.Load()
		if err != nil {
			return nil, err
		}
		recovered := false
		for _, value := range snapshot.Operations {
			operation := cloneLongRunningOperation(value.Operation)
			if operation.GetState() == commonv1.OperationState_OPERATION_STATE_PENDING || operation.GetState() == commonv1.OperationState_OPERATION_STATE_RUNNING {
				operation.State = commonv1.OperationState_OPERATION_STATE_FAILED
				operation.Cancellable = false
				operation.TerminalError = &commonv1.MycelErrorDetail{Reason: "DAEMON_RESTARTED", RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION}
				operation.UpdateTime = timestamppb.New(options.now().UTC())
				value.Sequence++
				service.observeTerminal(value.Kind, "failed")
				recovered = true
			}
			service.operations[operation.GetOperationId()] = &localRetrievalMaintenanceOperation{operation: operation, digest: value.Digest, kind: value.Kind, target: cloneMaintenanceTarget(value.Target), sequence: value.Sequence, legacy: true}
		}
		beforePrune := len(service.operations)
		service.pruneLocked()
		recovered = recovered || len(service.operations) != beforePrune
		if recovered {
			if err := service.saveLocked(); err != nil {
				return nil, err
			}
		}
	}
	return service, nil
}

func (s *AdminRetrievalMaintenanceService) InspectRetrievalMaintenance(ctx context.Context, req *adminv1.InspectRetrievalMaintenanceRequest) (*adminv1.InspectRetrievalMaintenanceResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.read")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.InspectRetrievalMaintenanceResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_InspectRetrievalMaintenance_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	generations, err := s.filteredGenerations(ctx, scope, req.GetTarget())
	if err != nil {
		return nil, err
	}
	revision, err := s.revisions.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
	if err != nil {
		return nil, structured.Index(err)
	}
	operations, _, err := s.indexes.ListOperations(ctx, scope, []indexmodel.OperationState{indexmodel.OperationPending}, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	out := make([]*adminv1.IndexGeneration, 0, len(generations))
	outstanding := uint64(len(operations))
	if target := req.GetTarget(); target != nil && strings.TrimSpace(target.GetIndexId()) != "" && strings.TrimSpace(target.GetIndexVersionId()) != "" {
		versions, _, versionErr := s.indexes.ListVersions(ctx, scope, indexmodel.IndexID(strings.TrimSpace(target.GetIndexId())), nil, 0)
		if versionErr != nil {
			return nil, structured.Index(versionErr)
		}
		for _, version := range versions {
			if version.ID != indexmodel.IndexVersionID(strings.TrimSpace(target.GetIndexVersionId())) {
				continue
			}
			if version.Lifecycle == indexmodel.VersionLifecyclePreparing && version.Readiness != catalogmodel.ReadinessReady {
				outstanding++
			}
			if readiness, ok := s.indexes.(retrievalMaintenanceActivationReadiness); ok {
				ready, readinessErr := readiness.ReadyForActivation(ctx, scope, version.ID)
				if readinessErr != nil || !ready {
					outstanding++
				}
			}
			break
		}
	}
	for _, generation := range generations {
		out = append(out, indexGenerationToProto(scope, generation))
		// Superseded manifests are retained for history and should not count as lagging work.
		lagging := generation.AppliedRevision < revision || generation.DurableRevision < revision
		requiresWork := generation.State == indexmodel.GenerationStateBuilding || generation.State == indexmodel.GenerationStateCatchingUp || generation.State == indexmodel.GenerationStateFailed
		if generation.State != indexmodel.GenerationStateSuperseded && lagging {
			requiresWork = true
		}
		if requiresWork {
			outstanding++
		}
	}
	return &adminv1.InspectRetrievalMaintenanceResponse{Status: &adminv1.RetrievalMaintenanceStatus{Target: cloneMaintenanceTarget(req.GetTarget()), Generations: out, VisibleRevision: domainRevision(scope.DomainID, revision), DesiredRevision: domainRevision(scope.DomainID, revision), OutstandingWork: outstanding}}, nil
}

func (s *AdminRetrievalMaintenanceService) ValidateRetrievalMaintenance(ctx context.Context, req *adminv1.ValidateRetrievalMaintenanceRequest) (*adminv1.ValidateRetrievalMaintenanceResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.read")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.ValidateRetrievalMaintenanceResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_ValidateRetrievalMaintenance_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	generations, err := s.filteredGenerations(ctx, scope, req.GetTarget())
	if err != nil {
		return nil, err
	}
	revision, err := s.revisions.IndexBuildCurrentRevision(ctx, scope.SpaceID, scope.DomainID)
	if err != nil {
		return nil, structured.Index(err)
	}
	valid := true
	diagnostics := []*commonv1.ValidationDiagnostic{}
	if maintenanceTargetSpecifiesIndex(req.GetTarget()) && len(generations) == 0 {
		valid = false
		diagnostics = append(diagnostics, &commonv1.ValidationDiagnostic{Code: "INDEX_GENERATION_NOT_FOUND", Severity: commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_ERROR, Message: "no matching local index generation is available"})
	}
	for _, generation := range generations {
		if generation.State == indexmodel.GenerationStateFailed {
			valid = false
			diagnostics = append(diagnostics, &commonv1.ValidationDiagnostic{Code: "INDEX_GENERATION_FAILED", Severity: commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_ERROR, Message: "a matching index generation is failed"})
		}
	}
	if !maintenanceTargetSpecifiesIndex(req.GetTarget()) {
		if validator, ok := s.revisions.(retrievalMaintenanceVectorValidator); ok {
			if err := validator.ValidateEmbeddingVectors(ctx, scope.SpaceID, scope.DomainID); err != nil {
				valid = false
				diagnostics = append(diagnostics, &commonv1.ValidationDiagnostic{Code: "AUTHORITATIVE_VECTOR_INTEGRITY_FAILED", Severity: commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_ERROR, Message: "authoritative vector integrity validation failed; restore is required before retrieval can continue"})
			}
		}
	}
	return &adminv1.ValidateRetrievalMaintenanceResponse{Valid: valid, Diagnostics: diagnostics, ValidatedRevision: domainRevision(scope.DomainID, revision)}, nil
}

func (s *AdminRetrievalMaintenanceService) StartRetrievalRebuild(ctx context.Context, req *adminv1.StartRetrievalRebuildRequest) (*adminv1.StartRetrievalRebuildResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.StartRetrievalRebuildResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_StartRetrievalRebuild_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	target := cloneMaintenanceTarget(req.GetTarget())
	if target.GetEmbeddingDefinitionVersionId() != "" {
		return nil, status.Error(codes.InvalidArgument, "index rebuild does not accept an embedding definition target")
	}
	if err := s.validateIndexTarget(ctx, scope, target); err != nil {
		return nil, err
	}
	operation, err := s.start(ctx, scope, principalID, adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_REBUILD, target, req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.StartRetrievalRebuildResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) StartRetrievalCompaction(ctx context.Context, req *adminv1.StartRetrievalCompactionRequest) (*adminv1.StartRetrievalCompactionResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.StartRetrievalCompactionResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_StartRetrievalCompaction_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	target := cloneMaintenanceTarget(req.GetTarget())
	if target.GetEmbeddingDefinitionVersionId() != "" && maintenanceTargetSpecifiesIndex(target) {
		return nil, status.Error(codes.InvalidArgument, "compaction target must select either index or vector storage")
	}
	if maintenanceTargetSpecifiesIndex(target) {
		if err := s.validateIndexTarget(ctx, scope, target); err != nil {
			return nil, err
		}
	}
	kind := adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_VECTOR_COMPACTION
	if maintenanceTargetSpecifiesIndex(target) {
		kind = adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_COMPACTION
	}
	operation, err := s.start(ctx, scope, principalID, kind, target, req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.StartRetrievalCompactionResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) StartManagedEmbeddingGeneration(ctx context.Context, req *adminv1.StartManagedEmbeddingGenerationRequest) (*adminv1.StartManagedEmbeddingGenerationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.StartManagedEmbeddingGenerationResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_StartManagedEmbeddingGeneration_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	operation, err := s.startSchemaWork(ctx, req.GetScope(), req.GetEmbeddingDefinitionVersionId(), req.GetIdempotencyKey(), adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION)
	if err != nil {
		return nil, err
	}
	return &adminv1.StartManagedEmbeddingGenerationResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) StartEmbeddingBackfill(ctx context.Context, req *adminv1.StartEmbeddingBackfillRequest) (*adminv1.StartEmbeddingBackfillResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.StartEmbeddingBackfillResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_StartEmbeddingBackfill_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	operation, err := s.startSchemaWork(ctx, req.GetScope(), req.GetEmbeddingDefinitionVersionId(), req.GetIdempotencyKey(), adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_EMBEDDING_BACKFILL)
	if err != nil {
		return nil, err
	}
	return &adminv1.StartEmbeddingBackfillResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) startSchemaWork(ctx context.Context, requested *commonv1.ResourceScope, definitionID, idempotencyKey string, kind adminv1.RetrievalMaintenanceKind) (*commonv1.LongRunningOperation, error) {
	scope, principalID, err := s.authorize(ctx, requested, "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	definitionID = strings.TrimSpace(definitionID)
	if definitionID == "" {
		return nil, status.Error(codes.InvalidArgument, "embedding_definition_version_id is required")
	}
	target := &adminv1.RetrievalMaintenanceTarget{EmbeddingDefinitionVersionId: definitionID}
	return s.start(ctx, scope, principalID, kind, target, idempotencyKey)
}

func (s *AdminRetrievalMaintenanceService) StartRetrievalReconciliation(ctx context.Context, req *adminv1.StartRetrievalReconciliationRequest) (*adminv1.StartRetrievalReconciliationResponse, error) {
	scope, principalID, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.StartRetrievalReconciliationResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_StartRetrievalReconciliation_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	operation, err := s.start(ctx, scope, principalID, adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION, cloneMaintenanceTarget(req.GetTarget()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.StartRetrievalReconciliationResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) RetryRetrievalMaintenanceOperation(ctx context.Context, req *adminv1.RetryRetrievalMaintenanceOperationRequest) (*adminv1.RetryRetrievalMaintenanceOperationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.RetryRetrievalMaintenanceOperationResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_RetryRetrievalMaintenanceOperation_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	id := indexmodel.OperationID(strings.TrimSpace(req.GetOperationId()))
	value, err := s.loadMaintenanceOperation(ctx, scope, id)
	if err != nil {
		return nil, structured.Index(err)
	}
	value, err = s.persistPendingMaintenanceOperation(ctx, scope, value)
	if err != nil {
		return nil, structured.Index(err)
	}
	value, err = s.reconcileStaleMaintenanceOperation(ctx, scope, value)
	if err != nil {
		return nil, err
	}
	ownerNodeID, ownerTerm, err := s.currentOwner(scope)
	if err != nil {
		return nil, err
	}
	principal, _ := daemonauth.PrincipalFromContext(ctx)

	s.mu.Lock()
	if value.State == indexmodel.MaintenanceOperationRunning && s.maintenanceOwnerIsCurrent(value, ownerNodeID, ownerTerm) {
		if item := s.operations[string(id)]; item != nil && !item.legacy && item.attempt == value.Attempt && item.ownerEpoch == value.OwnerEpoch {
			s.mu.Unlock()
			return &adminv1.RetryRetrievalMaintenanceOperationResponse{Operation: maintenanceOperationToProto(scope, value)}, nil
		}
		s.mu.Unlock()
		return nil, structured.Error(codes.FailedPrecondition, "OPERATION_NOT_RETRYABLE", "maintenance operation owner is not available for retry", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	}
	if value.State != indexmodel.MaintenanceOperationFailed && value.State != indexmodel.MaintenanceOperationCancelled || value.TerminalErrorRetryDisposition == "NO_RETRY" {
		s.mu.Unlock()
		return nil, structured.Error(codes.FailedPrecondition, "OPERATION_NOT_RETRYABLE", "maintenance operation is not retryable", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	}
	kindValue, ok := adminv1.RetrievalMaintenanceKind_value[value.Kind]
	if !ok {
		s.mu.Unlock()
		return nil, structured.Error(codes.FailedPrecondition, "OPERATION_NOT_RETRYABLE", "maintenance operation kind is unavailable", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	}
	kind := adminv1.RetrievalMaintenanceKind(kindValue)
	target := maintenanceTargetFromModel(value.Target)
	run := s.runForOperation(scope, kind, target)
	if run == nil {
		s.mu.Unlock()
		return nil, structured.Error(codes.FailedPrecondition, "OPERATION_NOT_RETRYABLE", "maintenance operation owner is unavailable", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	}
	retried, _, err := s.indexes.RetryMaintenanceOperation(ctx, indexservice.RetryMaintenanceOperationInput{
		Scope: scope, OperationID: value.ID, ExpectedLogicalRevision: value.LogicalRevision,
		ExpectedAttempt: value.Attempt, OwnerNodeID: ownerNodeID, OwnerTerm: ownerTerm, OwnerEpoch: s.ownerEpoch,
	})
	if err != nil {
		s.mu.Unlock()
		return nil, structured.Index(err)
	}
	item := &localRetrievalMaintenanceOperation{
		operation: maintenanceOperationToProto(scope, retried), digest: retried.RequestDigest,
		kind: kind, target: target, run: run, sequence: retried.LogicalRevision,
		attempt: retried.Attempt, ownerNodeID: retried.OwnerNodeID, ownerTerm: retried.OwnerTerm,
		ownerEpoch: retried.OwnerEpoch, principal: principal,
	}
	s.operations[string(id)] = item
	operation := cloneLongRunningOperation(item.operation)
	s.mu.Unlock()
	s.launch(ctx, item, run)
	return &adminv1.RetryRetrievalMaintenanceOperationResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) GetRetrievalMaintenanceOperation(ctx context.Context, req *adminv1.GetRetrievalMaintenanceOperationRequest) (*adminv1.GetRetrievalMaintenanceOperationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.read")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.GetRetrievalMaintenanceOperationResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_GetRetrievalMaintenanceOperation_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	operation, err := s.getOperation(ctx, scope, req.GetOperationId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetRetrievalMaintenanceOperationResponse{Operation: operation}, nil
}

func (s *AdminRetrievalMaintenanceService) ListRetrievalMaintenanceOperations(ctx context.Context, req *adminv1.ListRetrievalMaintenanceOperationsRequest) (*adminv1.ListRetrievalMaintenanceOperationsResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.read")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.ListRetrievalMaintenanceOperationsResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_ListRetrievalMaintenanceOperations_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	kindFilter := map[string]struct{}{}
	for _, kind := range req.GetKind() {
		kindFilter[kind.String()] = struct{}{}
	}
	stateFilter := map[commonv1.OperationState]struct{}{}
	for _, state := range req.GetState() {
		stateFilter[state] = struct{}{}
	}
	operations := []*commonv1.LongRunningOperation{}
	authoritative, _, err := s.indexes.ListOperations(ctx, scope, nil, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	for _, value := range authoritative {
		operations = append(operations, maintenanceIndexOperationToProto(scope, value))
	}
	s.mu.Lock()
	legacyIDs := make([]string, 0)
	for id, item := range s.operations {
		if item.legacy && item.operation.GetScope().GetSpaceId() == scope.SpaceID && item.operation.GetScope().GetDomainId() == scope.DomainID {
			legacyIDs = append(legacyIDs, id)
		}
	}
	s.mu.Unlock()
	for _, id := range legacyIDs {
		if _, err := s.importLegacyOperation(ctx, scope, id); err != nil && !errors.Is(err, indexservice.ErrNotFound) {
			return nil, structured.Index(err)
		}
	}
	maintenanceOperations, _, err := s.indexes.ListMaintenanceOperations(ctx, scope, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	for _, value := range maintenanceOperations {
		value, err = s.reconcileStaleMaintenanceOperation(ctx, scope, value)
		if err != nil {
			return nil, err
		}
		operations = append(operations, maintenanceOperationToProto(scope, value))
	}
	filtered := operations[:0]
	for _, operation := range operations {
		if len(kindFilter) != 0 {
			if _, ok := kindFilter[operation.GetOperationType()]; !ok {
				continue
			}
		}
		if len(stateFilter) != 0 {
			if _, ok := stateFilter[operation.GetState()]; !ok {
				continue
			}
		}
		filtered = append(filtered, operation)
	}
	sort.Slice(filtered, func(i, j int) bool {
		left, right := filtered[i].GetCreateTime().AsTime(), filtered[j].GetCreateTime().AsTime()
		if !left.Equal(right) {
			return left.Before(right)
		}
		return filtered[i].GetOperationId() < filtered[j].GetOperationId()
	})
	filter := struct {
		Kinds  []adminv1.RetrievalMaintenanceKind
		States []commonv1.OperationState
	}{req.GetKind(), req.GetState()}
	offset, err := s.pageOffset(req.GetPageToken(), scope, filter, len(filtered))
	if err != nil {
		return nil, err
	}
	end := pageEnd(offset, normalizePageSize(req.GetPageSize()), len(filtered))
	next := ""
	if end < len(filtered) {
		next, err = s.tokens.Seal(maintenancePageToken{Version: 1, SpaceID: scope.SpaceID, DomainID: scope.DomainID, FilterSHA256: maintenanceDigest(filter), Offset: end})
		if err != nil {
			return nil, structured.Index(err)
		}
	}
	return &adminv1.ListRetrievalMaintenanceOperationsResponse{Operations: filtered[offset:end], NextPageToken: next}, nil
}

func (s *AdminRetrievalMaintenanceService) WatchRetrievalMaintenanceOperation(req *adminv1.WatchRetrievalMaintenanceOperationRequest, stream adminv1.AdminRetrievalMaintenanceService_WatchRetrievalMaintenanceOperationServer) error {
	ctx := stream.Context()
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.read")
	if err != nil {
		return err
	}
	sequence := req.GetCursor().GetEventSequence()
	token := req.GetCursor().GetToken()
	if sequence != 0 && len(token) == 0 {
		return status.Error(codes.InvalidArgument, "operation watch cursor token is required")
	}
	if len(token) != 0 {
		var cursor maintenanceWatchToken
		if err := s.tokens.Open(string(token), &cursor); err != nil || cursor.Version != 1 || cursor.OperationID != req.GetOperationId() || cursor.SpaceID != scope.SpaceID || cursor.DomainID != scope.DomainID || cursor.Sequence != sequence {
			return status.Error(codes.InvalidArgument, "operation watch cursor is invalid")
		}
		if cursor.ExpireUnix <= time.Now().UTC().Unix() {
			return structured.Error(codes.FailedPrecondition, "CURSOR_EXPIRED", "operation watch cursor has expired", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
		}
	}
	for {
		operation, getErr := s.getOperation(ctx, scope, req.GetOperationId())
		if getErr != nil {
			return getErr
		}
		current := s.operationSequence(operation)
		if current > sequence || sequence == 0 {
			sequence = current
			expireTime := time.Now().UTC().Add(10 * time.Minute)
			token, sealErr := s.tokens.Seal(maintenanceWatchToken{Version: 1, OperationID: operation.GetOperationId(), SpaceID: scope.SpaceID, DomainID: scope.DomainID, Sequence: sequence, ExpireUnix: expireTime.Unix()})
			if sealErr != nil {
				return structured.Index(sealErr)
			}
			cursor := &commonv1.OperationWatchCursor{OperationId: operation.GetOperationId(), EventSequence: sequence, Token: []byte(token), ExpireTime: timestamppb.New(expireTime)}
			if err := stream.Send(&adminv1.WatchRetrievalMaintenanceOperationResponse{EventSequence: sequence, Operation: operation, Cursor: cursor}); err != nil {
				return err
			}
		}
		if terminalOperationState(operation.GetState()) {
			return nil
		}
		timer := time.NewTimer(250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *AdminRetrievalMaintenanceService) CancelRetrievalMaintenanceOperation(ctx context.Context, req *adminv1.CancelRetrievalMaintenanceOperationRequest) (*adminv1.CancelRetrievalMaintenanceOperationResponse, error) {
	scope, _, err := s.authorize(ctx, req.GetScope(), "retrieval.maintenance.manage")
	if err != nil {
		return nil, err
	}
	forwarded := new(adminv1.CancelRetrievalMaintenanceOperationResponse)
	if handled, forwardErr := s.forwardMaintenanceIfNeeded(ctx, scope.SpaceID, adminv1.AdminRetrievalMaintenanceService_CancelRetrievalMaintenanceOperation_FullMethodName, req, forwarded); handled {
		if forwardErr != nil {
			return nil, forwardErr
		}
		return forwarded, nil
	}
	id := indexmodel.OperationID(strings.TrimSpace(req.GetOperationId()))
	value, err := s.loadMaintenanceOperation(ctx, scope, id)
	if err != nil {
		if errors.Is(err, indexservice.ErrNotFound) {
			if _, _, getErr := s.indexes.GetOperation(ctx, scope, id, 0); getErr == nil {
				return nil, operationNotCancellable()
			}
		}
		return nil, structured.Index(err)
	}
	value, err = s.reconcileStaleMaintenanceOperation(ctx, scope, value)
	if err != nil {
		return nil, err
	}
	if value.State != indexmodel.MaintenanceOperationRunning || !value.Cancellable {
		return nil, operationNotCancellable()
	}
	cancelled, _, err := s.transitionMaintenanceOperation(ctx, indexservice.TransitionMaintenanceOperationInput{
		Scope: scope, OperationID: value.ID, ExpectedLogicalRevision: value.LogicalRevision,
		ExpectedAttempt: value.Attempt, ExpectedOwnerNodeID: value.OwnerNodeID,
		ExpectedOwnerTerm: value.OwnerTerm, ExpectedOwnerEpoch: value.OwnerEpoch,
		State: indexmodel.MaintenanceOperationCancelled,
	})
	if err != nil {
		return nil, structured.Index(err)
	}
	s.mu.Lock()
	if item := s.operations[string(id)]; item != nil && item.attempt == value.Attempt && item.ownerEpoch == value.OwnerEpoch {
		if item.cancel != nil {
			item.cancel()
		}
		delete(s.operations, string(id))
	}
	s.mu.Unlock()
	if kindValue, ok := adminv1.RetrievalMaintenanceKind_value[value.Kind]; ok {
		s.observeTerminal(adminv1.RetrievalMaintenanceKind(kindValue), "cancelled")
	}
	return &adminv1.CancelRetrievalMaintenanceOperationResponse{Operation: maintenanceOperationToProto(scope, cancelled)}, nil
}

func (s *AdminRetrievalMaintenanceService) runForOperation(scope indexservice.Scope, kind adminv1.RetrievalMaintenanceKind, target *adminv1.RetrievalMaintenanceTarget) func(context.Context) error {
	target = cloneMaintenanceTarget(target)
	switch kind {
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_REBUILD:
		return func(runCtx context.Context) error {
			generations, err := s.filteredGenerations(runCtx, scope, target)
			if err != nil {
				return err
			}
			for _, generation := range generations {
				if generation.State != indexmodel.GenerationStateReady && generation.State != indexmodel.GenerationStateServing {
					continue
				}
				if _, err := s.store.Deactivate(runCtx, generation.IndexVersionID, generation.PartitionID); err != nil {
					return err
				}
			}
			return s.indexWorker.RunScope(runCtx, scope)
		}
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_COMPACTION:
		return func(runCtx context.Context) error {
			permit, err := s.admission.Acquire(runCtx, maintenancescheduler.Request{Class: maintenancescheduler.WorkIndexMerge, SpaceID: scope.SpaceID, DomainID: scope.DomainID, CPUUnits: 1, MemoryBytes: 1 << 20, IOBytes: 1 << 20})
			if err != nil {
				return err
			}
			defer permit.Release()
			generations, err := s.filteredGenerations(runCtx, scope, target)
			if err != nil {
				return err
			}
			if len(generations) == 0 {
				return indexservice.ErrNotFound
			}
			for _, generation := range generations {
				if generation.State != indexmodel.GenerationStateSuperseded {
					continue
				}
				if err := s.store.Retire(runCtx, generation.ID); err != nil && !errors.Is(err, indexstorage.ErrPinned) {
					return err
				}
			}
			return nil
		}
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_VECTOR_COMPACTION:
		return func(runCtx context.Context) error {
			return s.revisions.CompactEmbeddingVectors(runCtx, scope.SpaceID, scope.DomainID)
		}
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_EMBEDDING_BACKFILL:
		definitionID := strings.TrimSpace(target.GetEmbeddingDefinitionVersionId())
		if definitionID == "" {
			return nil
		}
		return func(runCtx context.Context) error {
			return s.schemaWorker.RunEmbeddingDefinition(runCtx, scope.SpaceID, scope.DomainID, definitionID)
		}
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION:
		return func(runCtx context.Context) error {
			return errors.Join(s.indexWorker.RunScope(runCtx, scope), s.schemaWorker.RunDomain(runCtx, scope.SpaceID, scope.DomainID))
		}
	default:
		return nil
	}
}

func (s *AdminRetrievalMaintenanceService) start(ctx context.Context, scope indexservice.Scope, principalID string, kind adminv1.RetrievalMaintenanceKind, target *adminv1.RetrievalMaintenanceTarget, idempotencyKey string) (*commonv1.LongRunningOperation, error) {
	idempotencyKey = strings.TrimSpace(idempotencyKey)
	if idempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	target = cloneMaintenanceTarget(target)
	run := s.runForOperation(scope, kind, target)
	if run == nil {
		return nil, structured.Error(codes.FailedPrecondition, "RETRIEVAL_MAINTENANCE_UNSUPPORTED", "maintenance operation owner is unavailable", commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION, nil)
	}
	digest := retrievalMaintenanceOperationDigest(scope.SpaceID, scope.DomainID, kind, target)
	id := indexmodel.OperationID(uuid.NewSHA1(retrievalMaintenanceNamespace, []byte(strings.Join([]string{principalID, scope.SpaceID, scope.DomainID, idempotencyKey}, "\x00"))).String())
	s.mu.Lock()
	legacy := s.operations[string(id)]
	if legacy != nil && legacy.legacy {
		if legacy.digest != digest {
			s.mu.Unlock()
			return nil, structured.Error(codes.Aborted, "IDEMPOTENCY_CONFLICT", "maintenance idempotency identity conflicts with existing work", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
		}
		s.mu.Unlock()
		return s.importLegacyOperation(ctx, scope, string(id))
	}
	s.mu.Unlock()

	ownerNodeID, ownerTerm, err := s.currentOwner(scope)
	if err != nil {
		return nil, err
	}
	principal, _ := daemonauth.PrincipalFromContext(ctx)
	record, _, err := s.indexes.CreateMaintenanceOperation(ctx, indexservice.CreateMaintenanceOperationInput{
		Scope: scope, PrincipalID: principalID, IdempotencyKey: idempotencyKey,
		Operation: indexmodel.MaintenanceOperation{
			ID: id, Kind: kind.String(), Target: maintenanceTargetToModel(target), RequestDigest: digest,
			State: indexmodel.MaintenanceOperationRunning, Cancellable: true, Attempt: 1,
			OwnerNodeID: ownerNodeID, OwnerTerm: ownerTerm, OwnerEpoch: s.ownerEpoch,
		},
	})
	if err != nil {
		return nil, structured.Index(err)
	}
	record, err = s.persistPendingMaintenanceOperation(ctx, scope, record)
	if err != nil {
		return nil, structured.Index(err)
	}
	record, err = s.reconcileStaleMaintenanceOperation(ctx, scope, record)
	if err != nil {
		return nil, err
	}
	operation := maintenanceOperationToProto(scope, record)
	if record.State != indexmodel.MaintenanceOperationRunning {
		return operation, nil
	}
	if !s.maintenanceOwnerIsCurrent(record, ownerNodeID, ownerTerm) {
		return nil, errIndexControlPlaneRoute
	}
	s.mu.Lock()
	if existing := s.operations[string(id)]; existing != nil && !existing.legacy && existing.attempt == record.Attempt && existing.ownerEpoch == record.OwnerEpoch {
		s.mu.Unlock()
		return operation, nil
	}
	item := &localRetrievalMaintenanceOperation{
		operation: operation, digest: digest, kind: kind, target: target, run: run,
		sequence: record.LogicalRevision, attempt: record.Attempt, ownerNodeID: record.OwnerNodeID,
		ownerTerm: record.OwnerTerm, ownerEpoch: record.OwnerEpoch, principal: principal,
	}
	s.operations[string(id)] = item
	s.mu.Unlock()
	s.launch(ctx, item, run)
	return operation, nil
}

func (s *AdminRetrievalMaintenanceService) transitionMaintenanceOperation(ctx context.Context, input indexservice.TransitionMaintenanceOperationInput) (indexmodel.MaintenanceOperation, uint64, error) {
	s.transitionMu.Lock()
	defer s.transitionMu.Unlock()
	return s.indexes.TransitionMaintenanceOperation(ctx, input)
}

func (s *AdminRetrievalMaintenanceService) currentOwner(scope indexservice.Scope) (uint64, uint64, error) {
	if s.leaderForwarding == nil {
		return 0, 0, nil
	}
	route, err := s.leaderForwarding.route(scope.SpaceID)
	if err != nil {
		return 0, 0, err
	}
	if route.local == 0 || route.local != route.leader || route.term == 0 {
		return 0, 0, errIndexControlPlaneRoute
	}
	return uint64(route.local), route.term, nil
}

func (s *AdminRetrievalMaintenanceService) maintenanceOwnerIsCurrent(operation indexmodel.MaintenanceOperation, nodeID, term uint64) bool {
	return operation.OwnerNodeID == nodeID && operation.OwnerTerm == term && operation.OwnerEpoch == s.ownerEpoch
}

func (s *AdminRetrievalMaintenanceService) reconcileStaleMaintenanceOperation(ctx context.Context, scope indexservice.Scope, operation indexmodel.MaintenanceOperation) (indexmodel.MaintenanceOperation, error) {
	if operation.State != indexmodel.MaintenanceOperationRunning {
		return operation, nil
	}
	ownerNodeID, ownerTerm, err := s.currentOwner(scope)
	if err != nil {
		return indexmodel.MaintenanceOperation{}, err
	}
	if s.maintenanceOwnerIsCurrent(operation, ownerNodeID, ownerTerm) {
		return operation, nil
	}
	updated, _, err := s.transitionMaintenanceOperation(ctx, indexservice.TransitionMaintenanceOperationInput{
		Scope: scope, OperationID: operation.ID, ExpectedLogicalRevision: operation.LogicalRevision,
		ExpectedAttempt: operation.Attempt, ExpectedOwnerNodeID: operation.OwnerNodeID,
		ExpectedOwnerTerm: operation.OwnerTerm, ExpectedOwnerEpoch: operation.OwnerEpoch,
		State: indexmodel.MaintenanceOperationFailed, TerminalErrorReason: "MAINTENANCE_LEADER_CHANGED",
		TerminalErrorRetryDisposition: "OPERATOR_ACTION", TerminalErrorMetadata: map[string]string{"cause_code": codes.Unavailable.String()},
	})
	if err != nil {
		if errors.Is(err, indexservice.ErrPreconditionChanged) {
			latest, _, readErr := s.indexes.GetMaintenanceOperation(ctx, scope, operation.ID, 0)
			if readErr == nil {
				return latest, nil
			}
		}
		return indexmodel.MaintenanceOperation{}, structured.Index(err)
	}
	s.mu.Lock()
	if item := s.operations[string(operation.ID)]; item != nil && item.ownerEpoch == operation.OwnerEpoch && item.attempt == operation.Attempt {
		if item.cancel != nil {
			item.cancel()
		}
		delete(s.operations, string(operation.ID))
	}
	s.mu.Unlock()
	if kindValue, ok := adminv1.RetrievalMaintenanceKind_value[operation.Kind]; ok {
		s.observeTerminal(adminv1.RetrievalMaintenanceKind(kindValue), "failed")
	}
	return updated, nil
}

func (s *AdminRetrievalMaintenanceService) importLegacyOperation(ctx context.Context, scope indexservice.Scope, id string) (*commonv1.LongRunningOperation, error) {
	s.mu.Lock()
	item := s.operations[id]
	if item == nil || !item.legacy || item.operation.GetScope().GetSpaceId() != scope.SpaceID || item.operation.GetScope().GetDomainId() != scope.DomainID {
		s.mu.Unlock()
		return nil, indexservice.ErrNotFound
	}
	legacy := *item
	legacy.operation = cloneLongRunningOperation(item.operation)
	legacy.target = cloneMaintenanceTarget(item.target)
	s.mu.Unlock()
	ownerNodeID, ownerTerm, err := s.currentOwner(scope)
	if err != nil {
		return nil, err
	}
	state := indexmodel.MaintenanceOperationFailed
	reason, disposition := "DAEMON_RESTARTED", "OPERATOR_ACTION"
	metadata := map[string]string(nil)
	switch legacy.operation.GetState() {
	case commonv1.OperationState_OPERATION_STATE_SUCCEEDED:
		state, reason, disposition = indexmodel.MaintenanceOperationSucceeded, "", ""
	case commonv1.OperationState_OPERATION_STATE_CANCELLED:
		state, reason, disposition = indexmodel.MaintenanceOperationCancelled, "", ""
	case commonv1.OperationState_OPERATION_STATE_FAILED:
		if legacy.operation.GetTerminalError() != nil {
			reason = safeRetrievalMaintenanceCauseReason(legacy.operation.GetTerminalError().GetReason())
			disposition = maintenanceRetryDispositionFromProto(legacy.operation.GetTerminalError().GetRetryDisposition())
			metadata = cloneMaintenanceMetadataMap(legacy.operation.GetTerminalError().GetMetadata())
		}
		if reason == "" {
			reason = "RETRIEVAL_MAINTENANCE_FAILED"
		}
		if disposition == "" {
			disposition = "OPERATOR_ACTION"
		}
	default:
		// A prior process may have stopped after persisting a nonterminal state.
		state = indexmodel.MaintenanceOperationFailed
	}
	operation := indexmodel.MaintenanceOperation{
		ID: indexmodel.OperationID(id), Kind: legacy.kind.String(), Target: maintenanceTargetToModel(legacy.target),
		RequestDigest: legacy.digest, State: state, Cancellable: state == indexmodel.MaintenanceOperationRunning,
		TerminalErrorReason: reason, TerminalErrorRetryDisposition: disposition, TerminalErrorMetadata: metadata,
		Attempt: 1, OwnerNodeID: ownerNodeID, OwnerTerm: ownerTerm, OwnerEpoch: s.ownerEpoch,
	}
	principalID, idempotencyKey := "system:retrieval-maintenance-migration", "legacy:"+id
	migrated, _, err := s.indexes.CreateMaintenanceOperation(ctx, indexservice.CreateMaintenanceOperationInput{Scope: scope, PrincipalID: principalID, IdempotencyKey: idempotencyKey, Operation: operation})
	if err != nil {
		return nil, structured.Index(err)
	}
	s.mu.Lock()
	if current := s.operations[id]; current != nil && current.legacy {
		delete(s.operations, id)
	}
	s.mu.Unlock()
	return maintenanceOperationToProto(scope, migrated), nil
}

func retrievalMaintenanceTerminalError(err error) *commonv1.MycelErrorDetail {
	detail := &commonv1.MycelErrorDetail{
		Reason:           "RETRIEVAL_MAINTENANCE_FAILED",
		RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION,
	}
	st, ok := status.FromError(err)
	if !ok || st.Code() == codes.Unknown || st.Code() == codes.OK {
		return detail
	}
	detail.Metadata = map[string]string{"cause_code": st.Code().String()}
	var causeReason string
	var retryDisposition commonv1.RetryDisposition
	for _, item := range st.Details() {
		switch value := item.(type) {
		case *errdetails.ErrorInfo:
			if value.GetDomain() == structured.ErrorInfoDomain {
				causeReason = safeRetrievalMaintenanceCauseReason(value.GetReason())
			}
		case *commonv1.MycelErrorDetail:
			if value.GetRetryDisposition() >= commonv1.RetryDisposition_RETRY_DISPOSITION_SAME_IDENTITY && value.GetRetryDisposition() <= commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY {
				retryDisposition = value.GetRetryDisposition()
			}
		}
	}
	if causeReason != "" {
		detail.Reason = causeReason
	}
	if retryDisposition != commonv1.RetryDisposition_RETRY_DISPOSITION_UNSPECIFIED {
		detail.RetryDisposition = retryDisposition
	} else if st.Code() == codes.Unavailable {
		if causeReason == "" {
			detail.Reason = "RETRIEVAL_MAINTENANCE_DEPENDENCY_UNAVAILABLE"
		}
		detail.RetryDisposition = commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE
	}
	if causeReason == "INFERENCE_PROVIDER_OUTCOME_AMBIGUOUS" && retryDisposition == commonv1.RetryDisposition_RETRY_DISPOSITION_UNSPECIFIED {
		detail.RetryDisposition = commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY
	}
	return detail
}

func safeRetrievalMaintenanceCauseReason(value string) string {
	value = strings.TrimSpace(value)
	if len(value) == 0 || len(value) > 64 || value[0] < 'A' || value[0] > 'Z' {
		return ""
	}
	for index := range value {
		character := value[index]
		if (character < 'A' || character > 'Z') && (character < '0' || character > '9') && character != '_' {
			return ""
		}
	}
	return value
}

func (s *AdminRetrievalMaintenanceService) launch(parent context.Context, item *localRetrievalMaintenanceOperation, run func(context.Context) error) {
	runCtx, cancel := context.WithCancel(context.WithoutCancel(parent))
	runPrincipal, runHasPrincipal := daemonauth.PrincipalFromContext(runCtx)
	if (!runHasPrincipal || strings.TrimSpace(runPrincipal.AuthSessionID) == "") && strings.TrimSpace(item.principal.PrincipalID) != "" {
		runCtx = daemonauth.ContextWithPrincipal(runCtx, item.principal)
	}
	s.mu.Lock()
	item.cancel = cancel
	s.mu.Unlock()
	scope := indexservice.Scope{SpaceID: item.operation.GetScope().GetSpaceId(), DomainID: item.operation.GetScope().GetDomainId()}
	operationID := indexmodel.OperationID(item.operation.GetOperationId())
	if s.leaderForwarding != nil {
		go s.monitorMaintenanceOwner(runCtx, scope, item, cancel)
	}
	go func() {
		err := run(runCtx)
		cancel()
		item.terminalState = indexmodel.MaintenanceOperationSucceeded
		item.terminalReason = ""
		item.terminalRetryDisposition = ""
		item.terminalMetadata = nil
		outcome := "succeeded"
		if err != nil {
			detail := retrievalMaintenanceTerminalError(err)
			item.terminalState = indexmodel.MaintenanceOperationFailed
			item.terminalReason = detail.GetReason()
			item.terminalRetryDisposition = maintenanceRetryDispositionFromProto(detail.GetRetryDisposition())
			item.terminalMetadata = cloneMaintenanceMetadataMap(detail.GetMetadata())
			outcome = "failed"
		}
		s.mu.Lock()
		item.cancel = nil
		item.finishPending = true
		s.mu.Unlock()
		finishCtx, finishCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer finishCancel()
		current, _, readErr := s.indexes.GetMaintenanceOperation(finishCtx, scope, operationID, 0)
		finalRecord := current
		persistErr := readErr
		if readErr == nil {
			finalRecord, persistErr = s.persistPendingMaintenanceOperation(finishCtx, scope, current)
		}
		if persistErr != nil {
			slog.Warn("maintenance operation terminal state is pending durable commit")
		}
		if persistErr == nil && finalRecord.State == item.terminalState {
			s.observeTerminal(item.kind, outcome)
		}
	}()
}

func (s *AdminRetrievalMaintenanceService) monitorMaintenanceOwner(ctx context.Context, scope indexservice.Scope, item *localRetrievalMaintenanceOperation, cancel context.CancelFunc) {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			ownerNodeID, ownerTerm, err := s.currentOwner(scope)
			if err != nil || ownerNodeID != item.ownerNodeID || ownerTerm != item.ownerTerm || item.ownerEpoch != s.ownerEpoch {
				cancel()
				return
			}
		}
	}
}

func (s *AdminRetrievalMaintenanceService) persistPendingMaintenanceOperation(ctx context.Context, scope indexservice.Scope, operation indexmodel.MaintenanceOperation) (indexmodel.MaintenanceOperation, error) {
	s.mu.Lock()
	item := s.operations[string(operation.ID)]
	if item == nil || item.legacy || !item.finishPending || item.attempt != operation.Attempt || item.ownerEpoch != operation.OwnerEpoch {
		s.mu.Unlock()
		return operation, nil
	}
	state := item.terminalState
	reason, disposition := item.terminalReason, item.terminalRetryDisposition
	metadata := cloneMaintenanceMetadataMap(item.terminalMetadata)
	logicalRevision, attempt := item.sequence, item.attempt
	ownerNodeID, ownerTerm, ownerEpoch := item.ownerNodeID, item.ownerTerm, item.ownerEpoch
	s.mu.Unlock()
	currentOwnerNodeID, currentOwnerTerm, ownerErr := s.currentOwner(scope)
	if ownerErr != nil {
		return operation, ownerErr
	}
	if ownerNodeID != currentOwnerNodeID || ownerTerm != currentOwnerTerm || ownerEpoch != s.ownerEpoch {
		return operation, indexservice.ErrPreconditionChanged
	}
	updated, _, err := s.transitionMaintenanceOperation(ctx, indexservice.TransitionMaintenanceOperationInput{
		Scope: scope, OperationID: operation.ID, ExpectedLogicalRevision: logicalRevision,
		ExpectedAttempt: attempt, ExpectedOwnerNodeID: ownerNodeID, ExpectedOwnerTerm: ownerTerm,
		ExpectedOwnerEpoch: ownerEpoch, State: state, TerminalErrorReason: reason,
		TerminalErrorRetryDisposition: disposition, TerminalErrorMetadata: metadata,
	})
	if err != nil {
		if errors.Is(err, indexservice.ErrPreconditionChanged) {
			latest, _, readErr := s.indexes.GetMaintenanceOperation(ctx, scope, operation.ID, 0)
			if readErr == nil {
				s.mu.Lock()
				if current := s.operations[string(operation.ID)]; current == item {
					current.operation = maintenanceOperationToProto(scope, latest)
					current.sequence = latest.LogicalRevision
					current.finishPending = false
					delete(s.operations, string(operation.ID))
				}
				s.mu.Unlock()
				return latest, nil
			}
		}
		return operation, err
	}
	s.mu.Lock()
	if current := s.operations[string(operation.ID)]; current == item {
		current.operation = maintenanceOperationToProto(scope, updated)
		current.sequence = updated.LogicalRevision
		current.finishPending = false
		delete(s.operations, string(operation.ID))
	}
	s.mu.Unlock()
	return updated, nil
}

func (s *AdminRetrievalMaintenanceService) observeTerminal(kind adminv1.RetrievalMaintenanceKind, outcome string) {
	if s.observer == nil {
		return
	}
	operation := "reconcile"
	switch kind {
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_BUILD,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_REBUILD:
		operation = "build"
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_COMPACTION,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_VECTOR_COMPACTION:
		operation = "compact"
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_EMBEDDING_BACKFILL:
		operation = "generate"
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION:
		operation = "reconcile"
	}
	s.observer.ObserveMaintenanceOperation(operation, outcome)
}

func (s *AdminRetrievalMaintenanceService) loadMaintenanceOperation(ctx context.Context, scope indexservice.Scope, id indexmodel.OperationID) (indexmodel.MaintenanceOperation, error) {
	value, _, err := s.indexes.GetMaintenanceOperation(ctx, scope, id, 0)
	if errors.Is(err, indexservice.ErrNotFound) {
		if _, importErr := s.importLegacyOperation(ctx, scope, string(id)); importErr == nil {
			value, _, err = s.indexes.GetMaintenanceOperation(ctx, scope, id, 0)
		}
	}
	return value, err
}

func (s *AdminRetrievalMaintenanceService) getOperation(ctx context.Context, scope indexservice.Scope, id string) (*commonv1.LongRunningOperation, error) {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil, structured.Index(indexservice.ErrNotFound)
	}
	value, _, err := s.indexes.GetMaintenanceOperation(ctx, scope, indexmodel.OperationID(id), 0)
	if err == nil {
		value, err = s.persistPendingMaintenanceOperation(ctx, scope, value)
		if err == nil {
			value, err = s.reconcileStaleMaintenanceOperation(ctx, scope, value)
		}
		if err != nil {
			return nil, err
		}
		return maintenanceOperationToProto(scope, value), nil
	}
	if !errors.Is(err, indexservice.ErrNotFound) {
		return nil, structured.Index(err)
	}
	if legacy, legacyErr := s.importLegacyOperation(ctx, scope, id); legacyErr == nil {
		return legacy, nil
	} else if !errors.Is(legacyErr, indexservice.ErrNotFound) {
		return nil, legacyErr
	}
	indexOperation, _, err := s.indexes.GetOperation(ctx, scope, indexmodel.OperationID(id), 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	return maintenanceIndexOperationToProto(scope, indexOperation), nil
}

func (s *AdminRetrievalMaintenanceService) saveLocked() error {
	if s.stateStore == nil {
		return nil
	}
	snapshot := retrievalMaintenanceStateSnapshot{Operations: make([]retrievalMaintenanceStateRecord, 0, len(s.operations))}
	for _, item := range s.operations {
		snapshot.Operations = append(snapshot.Operations, retrievalMaintenanceStateRecord{Operation: cloneLongRunningOperation(item.operation), Digest: item.digest, Kind: item.kind, Target: cloneMaintenanceTarget(item.target), Sequence: item.sequence})
	}
	return s.stateStore.Save(snapshot)
}

func (s *AdminRetrievalMaintenanceService) pruneLocked() {
	if len(s.operations) <= s.retention {
		return
	}
	type terminalOperation struct {
		id   string
		time time.Time
	}
	terminal := make([]terminalOperation, 0, len(s.operations))
	for id, item := range s.operations {
		if terminalOperationState(item.operation.GetState()) {
			updated := time.Time{}
			if item.operation.GetUpdateTime() != nil {
				updated = item.operation.GetUpdateTime().AsTime()
			}
			terminal = append(terminal, terminalOperation{id: id, time: updated})
		}
	}
	sort.Slice(terminal, func(i, j int) bool {
		if terminal[i].time.Equal(terminal[j].time) {
			return terminal[i].id < terminal[j].id
		}
		return terminal[i].time.Before(terminal[j].time)
	})
	for len(s.operations) > s.retention && len(terminal) > 0 {
		delete(s.operations, terminal[0].id)
		terminal = terminal[1:]
	}
}

func (s *AdminRetrievalMaintenanceService) operationSequence(operation *commonv1.LongRunningOperation) uint64 {
	if revision := operation.GetLogicalIntentRevision(); revision != nil && revision.GetRevision() != 0 {
		return revision.GetRevision()
	}
	return 1
}

func (s *AdminRetrievalMaintenanceService) validateIndexTarget(ctx context.Context, scope indexservice.Scope, target *adminv1.RetrievalMaintenanceTarget) error {
	if !maintenanceTargetSpecifiesIndex(target) {
		return nil
	}
	indexID := indexmodel.IndexID(strings.TrimSpace(target.GetIndexId()))
	if versionID := indexmodel.IndexVersionID(strings.TrimSpace(target.GetIndexVersionId())); versionID != "" {
		version, _, err := s.indexes.GetVersion(ctx, scope, versionID, 0)
		if err != nil {
			return structured.Index(err)
		}
		if indexID != "" && version.IndexID != indexID {
			return structured.Index(indexservice.ErrNotFound)
		}
	}
	if indexID != "" && strings.TrimSpace(target.GetIndexVersionId()) == "" {
		versions, _, err := s.indexes.ListVersions(ctx, scope, indexID, nil, 0)
		if err != nil {
			return structured.Index(err)
		}
		if len(versions) == 0 {
			return structured.Index(indexservice.ErrNotFound)
		}
	}
	if strings.TrimSpace(target.GetIndexGenerationId()) != "" || strings.TrimSpace(target.GetPartitionKey()) != "" || target.GetNodeId() != 0 {
		generations, err := s.filteredGenerations(ctx, scope, target)
		if err != nil {
			return err
		}
		if len(generations) == 0 {
			return structured.Index(indexservice.ErrNotFound)
		}
	}
	return nil
}

func (s *AdminRetrievalMaintenanceService) filteredGenerations(ctx context.Context, scope indexservice.Scope, target *adminv1.RetrievalMaintenanceTarget) ([]indexmodel.Generation, error) {
	if target != nil && strings.TrimSpace(target.GetEmbeddingDefinitionVersionId()) != "" && !maintenanceTargetSpecifiesIndex(target) {
		return nil, nil
	}
	values, err := s.store.Generations(ctx)
	if err != nil {
		return nil, structured.Index(err)
	}
	allowedVersions := map[indexmodel.IndexVersionID]struct{}{}
	indexID, versionID := indexmodel.IndexID(strings.TrimSpace(target.GetIndexId())), indexmodel.IndexVersionID(strings.TrimSpace(target.GetIndexVersionId()))
	versions, _, err := s.indexes.ListVersions(ctx, scope, indexID, nil, 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	for _, version := range versions {
		if versionID == "" || version.ID == versionID {
			allowedVersions[version.ID] = struct{}{}
		}
	}
	out := make([]indexmodel.Generation, 0)
	for _, value := range values {
		if _, ok := allowedVersions[value.IndexVersionID]; !ok {
			continue
		}
		if target.GetIndexGenerationId() != "" && string(value.ID) != target.GetIndexGenerationId() || target.GetPartitionKey() != "" && value.PartitionKey != target.GetPartitionKey() || target.GetNodeId() != 0 && value.NodeID != target.GetNodeId() {
			continue
		}
		out = append(out, value)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *AdminRetrievalMaintenanceService) authorize(ctx context.Context, requested *commonv1.ResourceScope, capability string) (indexservice.Scope, string, error) {
	return authorizeIndexDomainScope(ctx, requested, s.spaces, capability, "retrieval maintenance")
}

type maintenancePageToken struct {
	Version      uint32 `json:"version"`
	SpaceID      string `json:"space_id"`
	DomainID     string `json:"domain_id"`
	FilterSHA256 string `json:"filter_sha256"`
	Offset       int    `json:"offset"`
}

type maintenanceWatchToken struct {
	Version     uint32 `json:"version"`
	OperationID string `json:"operation_id"`
	SpaceID     string `json:"space_id"`
	DomainID    string `json:"domain_id"`
	Sequence    uint64 `json:"sequence"`
	ExpireUnix  int64  `json:"expire_unix"`
}

func (s *AdminRetrievalMaintenanceService) pageOffset(token string, scope indexservice.Scope, filter any, count int) (int, error) {
	if token == "" {
		return 0, nil
	}
	var value maintenancePageToken
	if err := s.tokens.Open(token, &value); err != nil || value.Version != 1 || value.SpaceID != scope.SpaceID || value.DomainID != scope.DomainID || value.FilterSHA256 != maintenanceDigest(filter) || value.Offset < 0 || value.Offset > count {
		return 0, status.Error(codes.InvalidArgument, "page_token is invalid")
	}
	return value.Offset, nil
}

func retrievalMaintenanceOperationDigest(spaceID, domainID string, kind adminv1.RetrievalMaintenanceKind, target *adminv1.RetrievalMaintenanceTarget) string {
	material := struct {
		Scope  indexservice.Scope
		Kind   adminv1.RetrievalMaintenanceKind
		Target *adminv1.RetrievalMaintenanceTarget
	}{indexservice.Scope{SpaceID: strings.TrimSpace(spaceID), DomainID: strings.TrimSpace(domainID)}, kind, cloneMaintenanceTarget(target)}
	raw, _ := json.Marshal(material)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func maintenanceDigest(value any) string {
	raw, _ := json.Marshal(value)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func maintenanceIndexOperationToProto(scope indexservice.Scope, value indexmodel.OperationIntent) *commonv1.LongRunningOperation {
	out := indexOperationToProto(scope, value)
	switch value.Kind {
	case indexmodel.OperationBuildVersion:
		out.OperationType = adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_BUILD.String()
	case indexmodel.OperationRetireVersion, indexmodel.OperationDeleteIndex:
		out.OperationType = adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION.String()
	}
	return out
}

func maintenanceOperationToProto(scope indexservice.Scope, value indexmodel.MaintenanceOperation) *commonv1.LongRunningOperation {
	state := commonv1.OperationState_OPERATION_STATE_UNSPECIFIED
	switch value.State {
	case indexmodel.MaintenanceOperationRunning:
		state = commonv1.OperationState_OPERATION_STATE_RUNNING
	case indexmodel.MaintenanceOperationSucceeded:
		state = commonv1.OperationState_OPERATION_STATE_SUCCEEDED
	case indexmodel.MaintenanceOperationFailed:
		state = commonv1.OperationState_OPERATION_STATE_FAILED
	case indexmodel.MaintenanceOperationCancelled:
		state = commonv1.OperationState_OPERATION_STATE_CANCELLED
	}
	out := &commonv1.LongRunningOperation{
		OperationId: string(value.ID), OperationType: value.Kind,
		Scope:  &commonv1.OperationScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID},
		Target: maintenanceTargetToOperationTarget(maintenanceTargetFromModel(value.Target)),
		State:  state, Cancellable: value.Cancellable,
		LogicalIntentRevision: domainRevision(scope.DomainID, value.LogicalRevision),
		CreateTime:            timestamppb.New(value.CreateTime), UpdateTime: timestamppb.New(value.UpdateTime),
	}
	if value.State == indexmodel.MaintenanceOperationFailed {
		out.TerminalError = &commonv1.MycelErrorDetail{Reason: value.TerminalErrorReason, RetryDisposition: maintenanceRetryDispositionToProto(value.TerminalErrorRetryDisposition), Metadata: cloneMaintenanceMetadataMap(value.TerminalErrorMetadata)}
	}
	return out
}

func maintenanceTargetToModel(value *adminv1.RetrievalMaintenanceTarget) indexmodel.MaintenanceOperationTarget {
	value = cloneMaintenanceTarget(value)
	return indexmodel.MaintenanceOperationTarget{
		IndexID: indexmodel.IndexID(value.GetIndexId()), IndexVersionID: indexmodel.IndexVersionID(value.GetIndexVersionId()),
		IndexGenerationID: indexmodel.IndexGenerationID(value.GetIndexGenerationId()), PartitionKey: value.GetPartitionKey(),
		NodeID: value.GetNodeId(), EmbeddingDefinitionVersionID: value.GetEmbeddingDefinitionVersionId(),
	}
}

func maintenanceTargetFromModel(value indexmodel.MaintenanceOperationTarget) *adminv1.RetrievalMaintenanceTarget {
	return &adminv1.RetrievalMaintenanceTarget{
		IndexId: string(value.IndexID), IndexVersionId: string(value.IndexVersionID), IndexGenerationId: string(value.IndexGenerationID),
		PartitionKey: value.PartitionKey, NodeId: value.NodeID, EmbeddingDefinitionVersionId: value.EmbeddingDefinitionVersionID,
	}
}

func maintenanceRetryDispositionToProto(value string) commonv1.RetryDisposition {
	switch value {
	case "SAME_IDENTITY":
		return commonv1.RetryDisposition_RETRY_DISPOSITION_SAME_IDENTITY
	case "AFTER_STATE_CHANGE":
		return commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE
	case "OPERATOR_ACTION":
		return commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION
	case "NEW_IDENTITY":
		return commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY
	case "NO_RETRY":
		return commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY
	default:
		return commonv1.RetryDisposition_RETRY_DISPOSITION_UNSPECIFIED
	}
}

func maintenanceRetryDispositionFromProto(value commonv1.RetryDisposition) string {
	switch value {
	case commonv1.RetryDisposition_RETRY_DISPOSITION_SAME_IDENTITY:
		return "SAME_IDENTITY"
	case commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE:
		return "AFTER_STATE_CHANGE"
	case commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION:
		return "OPERATOR_ACTION"
	case commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY:
		return "NEW_IDENTITY"
	case commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY:
		return "NO_RETRY"
	default:
		return ""
	}
}

func cloneMaintenanceMetadataMap(value map[string]string) map[string]string {
	if len(value) == 0 {
		return nil
	}
	out := make(map[string]string, len(value))
	for key, item := range value {
		out[key] = item
	}
	return out
}

func maintenanceTargetToOperationTarget(value *adminv1.RetrievalMaintenanceTarget) *commonv1.OperationTarget {
	if value == nil {
		return &commonv1.OperationTarget{ResourceType: "retrieval"}
	}
	resourceID, versionID, resourceType := value.GetIndexId(), value.GetIndexVersionId(), "index"
	if value.GetEmbeddingDefinitionVersionId() != "" {
		resourceID, versionID, resourceType = value.GetEmbeddingDefinitionVersionId(), value.GetEmbeddingDefinitionVersionId(), "embedding_definition"
	} else if value.GetIndexGenerationId() != "" {
		resourceID, resourceType = value.GetIndexGenerationId(), "index_generation"
	}
	return &commonv1.OperationTarget{ResourceType: resourceType, ResourceId: resourceID, VersionId: versionID}
}

func cloneMaintenanceTarget(value *adminv1.RetrievalMaintenanceTarget) *adminv1.RetrievalMaintenanceTarget {
	if value == nil {
		return &adminv1.RetrievalMaintenanceTarget{}
	}
	return &adminv1.RetrievalMaintenanceTarget{IndexId: strings.TrimSpace(value.GetIndexId()), IndexVersionId: strings.TrimSpace(value.GetIndexVersionId()), IndexGenerationId: strings.TrimSpace(value.GetIndexGenerationId()), PartitionKey: strings.TrimSpace(value.GetPartitionKey()), NodeId: value.GetNodeId(), EmbeddingDefinitionVersionId: strings.TrimSpace(value.GetEmbeddingDefinitionVersionId())}
}

func maintenanceTargetSpecifiesIndex(value *adminv1.RetrievalMaintenanceTarget) bool {
	return value != nil && (value.GetIndexId() != "" || value.GetIndexVersionId() != "" || value.GetIndexGenerationId() != "" || value.GetPartitionKey() != "" || value.GetNodeId() != 0)
}

func terminalOperationState(value commonv1.OperationState) bool {
	return value == commonv1.OperationState_OPERATION_STATE_SUCCEEDED || value == commonv1.OperationState_OPERATION_STATE_FAILED || value == commonv1.OperationState_OPERATION_STATE_CANCELLED
}

func operationNotCancellable() error {
	return structured.Error(codes.FailedPrecondition, "OPERATION_NOT_CANCELLABLE", "maintenance operation is not cancellable", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil, &errdetails.PreconditionFailure{Violations: []*errdetails.PreconditionFailure_Violation{{Type: "OPERATION_NOT_CANCELLABLE", Subject: "operation_id"}}})
}

func cloneLongRunningOperation(value *commonv1.LongRunningOperation) *commonv1.LongRunningOperation {
	if value == nil {
		return nil
	}
	return proto.Clone(value).(*commonv1.LongRunningOperation)
}
