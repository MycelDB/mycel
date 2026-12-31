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
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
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
	operation *commonv1.LongRunningOperation
	digest    string
	kind      adminv1.RetrievalMaintenanceKind
	target    *adminv1.RetrievalMaintenanceTarget
	run       func(context.Context) error
	cancel    context.CancelFunc
	sequence  uint64
	principal daemonauth.Principal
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

	mu         sync.Mutex
	operations map[string]*localRetrievalMaintenanceOperation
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
	service := &AdminRetrievalMaintenanceService{indexes: indexes, store: store, revisions: revisions, indexWorker: indexWorker, schemaWorker: schemaWorker, admission: admission, spaces: spaces, tokens: tokens, stateStore: options.stateStore, retention: options.terminalRetention, now: options.now, observer: options.observer, operations: map[string]*localRetrievalMaintenanceOperation{}}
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
			service.operations[operation.GetOperationId()] = &localRetrievalMaintenanceOperation{operation: operation, digest: value.Digest, kind: value.Kind, target: cloneMaintenanceTarget(value.Target), sequence: value.Sequence}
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
		if generation.State == indexmodel.GenerationStateBuilding || generation.State == indexmodel.GenerationStateCatchingUp || generation.State == indexmodel.GenerationStateFailed || generation.AppliedRevision < revision || generation.DurableRevision < revision {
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
	s.mu.Lock()
	item := s.operations[strings.TrimSpace(req.GetOperationId())]
	if item == nil || item.operation.GetScope().GetSpaceId() != scope.SpaceID || item.operation.GetScope().GetDomainId() != scope.DomainID {
		s.mu.Unlock()
		return nil, structured.Index(indexservice.ErrNotFound)
	}
	if item.operation.GetState() != commonv1.OperationState_OPERATION_STATE_FAILED && item.operation.GetState() != commonv1.OperationState_OPERATION_STATE_CANCELLED {
		s.mu.Unlock()
		return nil, structured.Error(codes.FailedPrecondition, "OPERATION_NOT_RETRYABLE", "maintenance operation is not retryable", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	}
	run := item.run
	if run == nil {
		run = s.runForOperation(scope, item.kind, item.target)
	}
	if run == nil {
		s.mu.Unlock()
		return nil, structured.Error(codes.FailedPrecondition, "OPERATION_NOT_RETRYABLE", "maintenance operation owner is unavailable", commonv1.RetryDisposition_RETRY_DISPOSITION_NO_RETRY, nil)
	}
	item.run = run
	if principal, ok := daemonauth.PrincipalFromContext(ctx); ok {
		item.principal = principal
	}
	item.operation.State = commonv1.OperationState_OPERATION_STATE_PENDING
	item.operation.Cancellable = true
	item.operation.TerminalError = nil
	item.operation.UpdateTime = timestamppb.New(s.now().UTC())
	item.sequence++
	if err := s.saveLocked(); err != nil {
		s.mu.Unlock()
		return nil, structured.Index(err)
	}
	s.mu.Unlock()
	s.launch(ctx, item, run)
	s.mu.Lock()
	operation := cloneLongRunningOperation(item.operation)
	s.mu.Unlock()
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
	for _, item := range s.operations {
		if item.operation.GetScope().GetSpaceId() == scope.SpaceID && item.operation.GetScope().GetDomainId() == scope.DomainID {
			operations = append(operations, cloneLongRunningOperation(item.operation))
		}
	}
	s.mu.Unlock()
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
	s.mu.Lock()
	item := s.operations[strings.TrimSpace(req.GetOperationId())]
	if item == nil || item.operation.GetScope().GetSpaceId() != scope.SpaceID || item.operation.GetScope().GetDomainId() != scope.DomainID {
		s.mu.Unlock()
		if _, _, getErr := s.indexes.GetOperation(ctx, scope, indexmodel.OperationID(req.GetOperationId()), 0); getErr == nil {
			return nil, operationNotCancellable()
		}
		return nil, structured.Index(indexservice.ErrNotFound)
	}
	if terminalOperationState(item.operation.GetState()) || item.cancel == nil {
		s.mu.Unlock()
		return nil, operationNotCancellable()
	}
	item.cancel()
	item.operation.State = commonv1.OperationState_OPERATION_STATE_CANCELLED
	item.operation.Cancellable = false
	item.operation.UpdateTime = timestamppb.New(s.now().UTC())
	item.sequence++
	if err := s.saveLocked(); err != nil {
		s.mu.Unlock()
		return nil, structured.Index(err)
	}
	operation := cloneLongRunningOperation(item.operation)
	s.mu.Unlock()
	s.observeTerminal(item.kind, "cancelled")
	return &adminv1.CancelRetrievalMaintenanceOperationResponse{Operation: operation}, nil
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
	id := uuid.NewSHA1(retrievalMaintenanceNamespace, []byte(strings.Join([]string{principalID, scope.SpaceID, scope.DomainID, idempotencyKey}, "\x00"))).String()
	s.mu.Lock()
	if existing := s.operations[id]; existing != nil {
		if existing.digest != digest {
			s.mu.Unlock()
			return nil, structured.Error(codes.Aborted, "IDEMPOTENCY_CONFLICT", "maintenance idempotency identity conflicts with existing work", commonv1.RetryDisposition_RETRY_DISPOSITION_NEW_IDENTITY, nil)
		}
		operation := cloneLongRunningOperation(existing.operation)
		s.mu.Unlock()
		return operation, nil
	}
	now := timestamppb.New(s.now().UTC())
	operation := &commonv1.LongRunningOperation{OperationId: id, OperationType: kind.String(), Scope: &commonv1.OperationScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID}, Target: maintenanceTargetToOperationTarget(target), State: commonv1.OperationState_OPERATION_STATE_PENDING, Cancellable: true, CreateTime: now, UpdateTime: now}
	principal, _ := daemonauth.PrincipalFromContext(ctx)
	item := &localRetrievalMaintenanceOperation{operation: operation, digest: digest, kind: kind, target: target, run: run, sequence: 1, principal: principal}
	s.operations[id] = item
	s.pruneLocked()
	if err := s.saveLocked(); err != nil {
		delete(s.operations, id)
		s.mu.Unlock()
		return nil, structured.Index(err)
	}
	s.mu.Unlock()
	s.launch(ctx, item, run)
	s.mu.Lock()
	started := cloneLongRunningOperation(item.operation)
	s.mu.Unlock()
	return started, nil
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
	if principal, ok := daemonauth.PrincipalFromContext(parent); ok {
		slog.Warn("diagnostic maintenance launch auth", "principal", principal.PrincipalID != "", "session", principal.AuthSessionID != "")
	} else {
		slog.Warn("diagnostic maintenance launch auth", "principal", false, "session", false)
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(parent))
	runPrincipal, runHasPrincipal := daemonauth.PrincipalFromContext(runCtx)
	if (!runHasPrincipal || strings.TrimSpace(runPrincipal.AuthSessionID) == "") && strings.TrimSpace(item.principal.PrincipalID) != "" {
		runCtx = daemonauth.ContextWithPrincipal(runCtx, item.principal)
	}
	s.mu.Lock()
	item.cancel = cancel
	item.operation.State = commonv1.OperationState_OPERATION_STATE_RUNNING
	item.operation.UpdateTime = timestamppb.New(s.now().UTC())
	item.sequence++
	if err := s.saveLocked(); err != nil {
		item.cancel = nil
		cancel()
		item.operation.State = commonv1.OperationState_OPERATION_STATE_FAILED
		item.operation.Cancellable = false
		item.operation.UpdateTime = timestamppb.New(s.now().UTC())
		item.operation.TerminalError = &commonv1.MycelErrorDetail{Reason: "OPERATION_STATE_PERSIST_FAILED", RetryDisposition: commonv1.RetryDisposition_RETRY_DISPOSITION_OPERATOR_ACTION}
		item.sequence++
		s.mu.Unlock()
		s.observeTerminal(item.kind, "failed")
		return
	}
	s.mu.Unlock()
	go func() {
		err := run(runCtx)
		s.mu.Lock()
		defer s.mu.Unlock()
		if item.operation.GetState() == commonv1.OperationState_OPERATION_STATE_CANCELLED {
			item.cancel = nil
			return
		}
		item.cancel = nil
		item.operation.Cancellable = false
		item.operation.UpdateTime = timestamppb.New(s.now().UTC())
		item.sequence++
		outcome := "succeeded"
		if err != nil {
			item.operation.State = commonv1.OperationState_OPERATION_STATE_FAILED
			item.operation.TerminalError = retrievalMaintenanceTerminalError(err)
			outcome = "failed"
		} else {
			item.operation.State = commonv1.OperationState_OPERATION_STATE_SUCCEEDED
		}
		s.pruneLocked()
		_ = s.saveLocked()
		s.observeTerminal(item.kind, outcome)
	}()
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

func (s *AdminRetrievalMaintenanceService) getOperation(ctx context.Context, scope indexservice.Scope, id string) (*commonv1.LongRunningOperation, error) {
	id = strings.TrimSpace(id)
	s.mu.Lock()
	if item := s.operations[id]; item != nil && item.operation.GetScope().GetSpaceId() == scope.SpaceID && item.operation.GetScope().GetDomainId() == scope.DomainID {
		operation := cloneLongRunningOperation(item.operation)
		s.mu.Unlock()
		return operation, nil
	}
	s.mu.Unlock()
	value, _, err := s.indexes.GetOperation(ctx, scope, indexmodel.OperationID(id), 0)
	if err != nil {
		return nil, structured.Index(err)
	}
	return maintenanceIndexOperationToProto(scope, value), nil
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
	s.mu.Lock()
	defer s.mu.Unlock()
	if item := s.operations[operation.GetOperationId()]; item != nil {
		return item.sequence
	}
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
	principal, err := principalFromContext(ctx)
	if err != nil {
		return indexservice.Scope{}, "", err
	}
	if requested == nil || strings.TrimSpace(requested.GetSpaceId()) == "" || strings.TrimSpace(requested.GetDomainId()) == "" {
		return indexservice.Scope{}, "", status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	scope := indexservice.Scope{SpaceID: strings.TrimSpace(requested.GetSpaceId()), DomainID: strings.TrimSpace(requested.GetDomainId())}
	if _, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, ""); err != nil {
		return indexservice.Scope{}, "", status.Error(codes.PermissionDenied, "retrieval maintenance scope is not authorized")
	}
	if err := s.spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability(capability)); err != nil {
		return indexservice.Scope{}, "", status.Error(codes.PermissionDenied, "retrieval maintenance capability is not authorized")
	}
	return scope, principal.PrincipalID, nil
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
