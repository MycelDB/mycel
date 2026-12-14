package client

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	structured "github.com/myceldb/mycel/internal/daemon/api/structured"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	sessionservice "github.com/myceldb/mycel/internal/session/service"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultRetrievalPageSize = uint32(100)
	maximumRetrievalPageSize = uint32(10_000)
	defaultRetrievalLease    = 2 * time.Minute
)

type exactRetrievalExecutor interface {
	CaptureSecurityBinding(context.Context, retrievalservice.ExecuteRequest) (uint64, retrievalmodel.SecurityBinding, error)
	RecheckSecurityBinding(context.Context, retrievalmodel.SecurityBinding) error
	ExecuteExact(context.Context, retrievalservice.ExecuteRequest) (retrievalmodel.ExecuteResult, error)
}

type retrievalQueryResolver interface {
	NewExecution() *retrievalservice.QueryEmbeddingExecution
	ResolveManagedQueryContract(context.Context, indexservice.Scope, definitionmodel.VersionID, string) (retrievalservice.ManagedQueryEmbeddingContract, error)
}

type retrievalContinuationManager interface {
	InspectBinding(context.Context, []byte) (retrievalservice.ContinuationBinding, error)
	RetainMaterializedOrder(context.Context, retrievalservice.ContinuationBinding, retrievalmodel.ExecuteResult, uint32, time.Duration) (*retrievalservice.RetrievalContinuationCursor, error)
	PageMaterializedOrder(context.Context, retrievalservice.ContinuationBinding, []byte, uint32) (retrievalservice.MaterializedPage, error)
}

type retrievalDomainAuthorizer interface {
	spaceservice.Manager
	AuthorizeDomainCapability(context.Context, string, string, string, string) error
}

type retrievalIndexCatalog interface {
	GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error)
	GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error)
}

type RetrievalService struct {
	clientv1.UnimplementedRetrievalServiceServer
	retrieval    exactRetrievalExecutor
	queries      retrievalQueryResolver
	continuation retrievalContinuationManager
	indexes      retrievalIndexCatalog
	spaces       retrievalDomainAuthorizer
	sessions     sessionservice.Manager
}

func NewRetrievalService(retrieval exactRetrievalExecutor, queries retrievalQueryResolver, continuation retrievalContinuationManager, indexes retrievalIndexCatalog, spaces retrievalDomainAuthorizer, sessions sessionservice.Manager) (*RetrievalService, error) {
	if retrieval == nil || queries == nil || continuation == nil || indexes == nil || spaces == nil || sessions == nil {
		return nil, errors.New("retrieval API dependencies are incomplete")
	}
	return &RetrievalService{retrieval: retrieval, queries: queries, continuation: continuation, indexes: indexes, spaces: spaces, sessions: sessions}, nil
}

func (s *RetrievalService) ExecuteRetrieval(ctx context.Context, req *clientv1.ExecuteRetrievalRequest) (*clientv1.ExecuteRetrievalResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "retrieval.execute")
	if err != nil {
		return nil, err
	}
	pageSize, err := retrievalPageSize(req.GetPageSize())
	if err != nil {
		return nil, err
	}
	selection, err := s.resolveReadSelection(ctx, principal.PrincipalID, scope, req.GetReadContext(), true)
	if err != nil {
		return nil, err
	}
	if len(req.GetPageToken()) != 0 {
		return s.executeContinuation(ctx, req, scope, principal.PrincipalID, principal.AuthSessionID, pageSize, selection)
	}
	if err := rejectUnreadyLexicalSpec(req.GetRetrieval()); err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	spec, err := s.parseVectorSpec(ctx, scope, req.GetRetrieval())
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if strings.TrimSpace(req.GetRetrievalRequestId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "retrieval_request_id is required")
	}
	baseRequest := spec.executeRequest(scope, principal.PrincipalID, principal.AuthSessionID, selection.revision)
	revision, security, err := s.retrieval.CaptureSecurityBinding(ctx, baseRequest)
	if err != nil {
		return nil, structured.Retrieval(err, retrievalErrorEvidence(scope, baseRequest))
	}
	if selection.minimum != 0 && revision < selection.minimum {
		return nil, structured.Error(codes.FailedPrecondition, "INDEX_COVERAGE_UNAVAILABLE", "minimum retrieval revision is not yet visible", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, &commonv1.MycelErrorDetail{Revision: domainRevisionToProto(scope.DomainID, revision)})
	}
	baseRequest.DataRevision = revision
	queryResult, err := s.queries.NewExecution().ResolveQueryEmbedding(ctx, spec.queryInput(scope, principal.PrincipalID, req.GetRetrievalRequestId(), revision, security))
	if err != nil {
		return nil, structured.Retrieval(err, retrievalErrorEvidence(scope, baseRequest))
	}
	baseRequest.EmbeddingTypeID = string(queryResult.EmbeddingType.ID)
	baseRequest.QueryVectorFloat32LE = queryResult.VectorFloat32LE
	result, err := s.retrieval.ExecuteExact(ctx, baseRequest)
	if err != nil {
		return nil, structured.Retrieval(err, retrievalErrorEvidence(scope, baseRequest))
	}
	if selection.requested != nil {
		result.Evidence.RequestedRevision = selection.requested.GetRevision()
	}
	if err := selection.recheck(ctx); err != nil {
		return nil, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "finalize retrieval API", "authorization changed during execution", err), retrievalErrorEvidence(scope, baseRequest))
	}
	binding := retrievalservice.ContinuationBinding{Scope: scope, PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, DataRevision: revision, Security: security, SnapshotExpireTime: selection.expireTime}
	return s.firstPage(ctx, result, binding, pageSize)
}

func (s *RetrievalService) executeContinuation(ctx context.Context, req *clientv1.ExecuteRetrievalRequest, scope indexservice.Scope, principalID, authSessionID string, pageSize uint32, selection retrievalReadSelection) (*clientv1.ExecuteRetrievalResponse, error) {
	binding, err := s.continuation.InspectBinding(ctx, req.GetPageToken())
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if binding.Scope != scope || strings.TrimSpace(binding.PrincipalID) != strings.TrimSpace(principalID) || strings.TrimSpace(binding.AuthSessionID) != strings.TrimSpace(authSessionID) {
		return nil, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "open retrieval cursor", "retrieval cursor does not belong to this request identity", nil), nil)
	}
	if selection.revision != 0 && selection.revision != binding.DataRevision || selection.minimum != 0 && binding.DataRevision < selection.minimum {
		return nil, structured.Retrieval(retrievalmodel.NewError(retrievalmodel.ReasonCursorExpired, "open retrieval cursor", "retrieval cursor snapshot does not match the selected read context", nil), nil)
	}
	if err := s.retrieval.RecheckSecurityBinding(ctx, binding.Security); err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	page, err := s.continuation.PageMaterializedOrder(ctx, binding, req.GetPageToken(), pageSize)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	return materializedPageToProto(scope.DomainID, page), nil
}

func (s *RetrievalService) firstPage(ctx context.Context, result retrievalmodel.ExecuteResult, binding retrievalservice.ContinuationBinding, pageSize uint32) (*clientv1.ExecuteRetrievalResponse, error) {
	delivered := pageSize
	if uint64(delivered) > uint64(len(result.Results)) {
		delivered = uint32(len(result.Results))
	}
	response := executeResultToProto(binding.Scope.DomainID, retrievalmodel.ExecuteResult{Results: result.Results[:delivered], Evidence: result.Evidence, Statistics: result.Statistics})
	cursor, err := s.continuation.RetainMaterializedOrder(ctx, binding, result, delivered, defaultRetrievalLease)
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	if cursor != nil {
		response.NextPage = &clientv1.RetrievalCursorEvidence{Token: cursor.Token, ExpireTime: timestamppb.New(cursor.ExpireTime)}
	}
	return response, nil
}

func (s *RetrievalService) ExplainRetrieval(ctx context.Context, req *clientv1.ExplainRetrievalRequest) (*clientv1.ExplainRetrievalResponse, error) {
	scope, principal, err := s.authorize(ctx, req.GetScope(), "retrieval.explain")
	if err != nil {
		return nil, err
	}
	selection, err := s.resolveReadSelection(ctx, principal.PrincipalID, scope, req.GetReadContext(), false)
	if err != nil {
		return nil, err
	}
	if err := rejectUnreadyLexicalSpec(req.GetRetrieval()); err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	spec, err := s.parseVectorSpec(ctx, scope, req.GetRetrieval())
	if err != nil {
		return nil, structured.Retrieval(err, nil)
	}
	resolvedIndexID, resolvedVersionID := strings.TrimSpace(spec.indexID), strings.TrimSpace(spec.indexVersionID)
	if resolvedIndexID != "" {
		index, _, getErr := s.indexes.GetIndex(ctx, scope, indexmodel.IndexID(resolvedIndexID), selection.revision)
		if getErr != nil {
			return nil, structured.Index(getErr)
		}
		if resolvedVersionID == "" {
			resolvedVersionID = string(index.ActiveVersionID)
		}
		if resolvedVersionID != "" {
			if _, _, getErr = s.indexes.GetVersion(ctx, scope, indexmodel.IndexVersionID(resolvedVersionID), selection.revision); getErr != nil {
				return nil, structured.Index(getErr)
			}
		}
	}
	operators := []*clientv1.RetrievalPlanOperator{}
	if spec.text != nil {
		operators = append(operators, retrievalOperator("resolve-query-embedding", clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_RESOLVE_QUERY_EMBEDDING))
	}
	operators = append(operators, retrievalOperator("resolve-embeddings", clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_RESOLVE_EMBEDDINGS))
	if spec.policy.Accuracy == retrievalmodel.AccuracyExact {
		operators = append(operators, retrievalOperator("vector-exact-search", clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_VECTOR_EXACT_SEARCH))
	} else {
		operators = append(operators, retrievalOperator("vector-authoritative-rerank", clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_VECTOR_RERANK))
	}
	operators = append(operators,
		retrievalOperator("entity-aggregate", clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_ENTITY_AGGREGATE),
		retrievalOperator("top-k", clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_TOP_K),
	)
	for index := 1; index < len(operators); index++ {
		operators[index].InputOperatorIds = []string{operators[index-1].OperatorId}
	}
	readOnly := !selection.readWrite
	preconditions := []*clientv1.RetrievalExecutionPrecondition{
		{Code: "READ_ONLY_TRANSACTION_REQUIRED", Description: "retrieval execution requires no read-write transaction overlay", Satisfied: readOnly},
		{Code: "RETRIEVAL_ACCURACY_POLICY_SUPPORTED", Description: "the selected exact, approximate, or automatic accuracy policy is supported", Satisfied: true},
	}
	fallback := commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_NONE
	if spec.policy.Coverage == retrievalmodel.CoverageSnapshotComplete {
		fallback = commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_PENDING_EXACT_SCAN
	}
	response := &clientv1.ExplainRetrievalResponse{Operators: operators, Preconditions: preconditions, RequestedPolicy: retrievalPolicyToProto(spec.policy), PlannedFallback: fallback, ResolvedIndexId: resolvedIndexID, ResolvedIndexVersionId: resolvedVersionID, ProviderInvocationRequiredAtExecution: spec.text != nil, ExecutableInSelectedTransaction: readOnly}
	if spec.text != nil {
		response.ResolvedEmbeddingDefinitionVersionId = spec.text.GetEmbeddingDefinitionVersionId()
		response.ResolvedInferenceProfileVersionId = spec.text.GetInferenceProfileVersionId()
	}
	return response, nil
}

func rejectUnreadyLexicalSpec(spec *clientv1.RetrievalSpec) error {
	if spec != nil && spec.GetLexical() != nil {
		return retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "open lexical retrieval", "native lexical serving is not enabled until the Phase 8 read-view and cutover gates pass", nil)
	}
	return nil
}

type retrievalReadSelection struct {
	revision   uint64
	minimum    uint64
	requested  *commonv1.DomainRevision
	expireTime time.Time
	readWrite  bool
	recheck    func(context.Context) error
}

func (s *RetrievalService) resolveReadSelection(ctx context.Context, principalID string, scope indexservice.Scope, readContext *commonv1.ReadContext, rejectReadWrite bool) (retrievalReadSelection, error) {
	selection := retrievalReadSelection{expireTime: time.Now().UTC().Add(defaultRetrievalLease), recheck: func(context.Context) error { return nil }}
	if readContext == nil || readContext.GetSelector() == nil {
		return selection, nil
	}
	switch selector := readContext.GetSelector().(type) {
	case *commonv1.ReadContext_Latest:
		if selector.Latest == nil {
			return retrievalReadSelection{}, status.Error(codes.InvalidArgument, "read_context.latest is required")
		}
		return selection, nil
	case *commonv1.ReadContext_ExactRevision:
		if err := validateRequestedRevision(selector.ExactRevision, scope.DomainID); err != nil {
			return retrievalReadSelection{}, err
		}
		selection.revision, selection.requested = selector.ExactRevision.GetRevision(), selector.ExactRevision
		return selection, nil
	case *commonv1.ReadContext_MinimumRevision:
		if err := validateRequestedRevision(selector.MinimumRevision, scope.DomainID); err != nil {
			return retrievalReadSelection{}, err
		}
		selection.minimum, selection.requested = selector.MinimumRevision.GetRevision(), selector.MinimumRevision
		return selection, nil
	case *commonv1.ReadContext_ReadOnlyTransactionId:
		if strings.TrimSpace(selector.ReadOnlyTransactionId) == "" {
			return retrievalReadSelection{}, status.Error(codes.InvalidArgument, "read_context.read_only_transaction_id is required")
		}
		tx, err := s.sessions.GetTransaction(ctx, principalID, selector.ReadOnlyTransactionId)
		if err != nil {
			return retrievalReadSelection{}, mapSessionError(err, "get retrieval transaction")
		}
		if tx.SpaceID != scope.SpaceID || tx.DomainID != scope.DomainID || tx.BaseRevision <= 0 {
			return retrievalReadSelection{}, status.Error(codes.FailedPrecondition, "transaction does not select this retrieval domain")
		}
		if tx.Mode == sessionmodel.TransactionModeReadWrite {
			if rejectReadWrite {
				return retrievalReadSelection{}, transactionLocalRetrievalError()
			}
			selection.readWrite = true
		}
		if tx.Mode == sessionmodel.TransactionModeReadOnly && (tx.State == sessionmodel.TransactionStateExpired || (!tx.ExpiresAt.IsZero() && !time.Now().UTC().Before(tx.ExpiresAt))) {
			return retrievalReadSelection{}, snapshotExpiredError(tx)
		}
		selection.revision = uint64(tx.BaseRevision)
		selection.requested = domainRevisionToProto(scope.DomainID, uint64(tx.BaseRevision))
		if !tx.ExpiresAt.IsZero() && tx.ExpiresAt.Before(selection.expireTime) {
			selection.expireTime = tx.ExpiresAt.UTC()
		}
		return selection, nil
	default:
		return retrievalReadSelection{}, status.Error(codes.InvalidArgument, "read_context selector is unsupported")
	}
}

func transactionLocalRetrievalError() error {
	return structured.Error(codes.FailedPrecondition, "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED", "retrieval execution is not supported in read-write transactions", commonv1.RetryDisposition_RETRY_DISPOSITION_AFTER_STATE_CHANGE, &commonv1.MycelErrorDetail{Retrieval: &commonv1.RetrievalErrorDetail{}}, &errdetails.PreconditionFailure{Violations: []*errdetails.PreconditionFailure_Violation{{Type: "READ_ONLY_TRANSACTION_REQUIRED", Subject: "read_context"}}})
}

type parsedVectorSpec struct {
	indexID              string
	indexVersionID       string
	definitionVersionIDs []string
	eligibleEntities     []retrievalmodel.EntityRef
	limit                uint32
	minimumScore         *float64
	policy               retrievalmodel.RetrievalPolicy
	typed                *clientv1.TypedQueryVector
	text                 *clientv1.NaturalLanguageVectorQuery
	embeddingTypeID      string
}

func (s *RetrievalService) parseVectorSpec(ctx context.Context, scope indexservice.Scope, retrieval *clientv1.RetrievalSpec) (parsedVectorSpec, error) {
	vector := retrieval.GetVector()
	if retrieval == nil || vector == nil || vector.GetQuery() == nil || vector.GetPopulation() == nil {
		return parsedVectorSpec{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval request", "vector retrieval, query, and population are required", nil)
	}
	if vector.GetLimit() == 0 || vector.GetLimit() > 100_000 {
		return parsedVectorSpec{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval request", "retrieval limit must be between 1 and 100000", nil)
	}
	out := parsedVectorSpec{indexID: strings.TrimSpace(vector.GetPopulation().GetIndexId()), indexVersionID: strings.TrimSpace(vector.GetPopulation().GetIndexVersionId()), definitionVersionIDs: append([]string(nil), vector.GetPopulation().GetEmbeddingDefinitionVersionIds()...), limit: vector.GetLimit(), minimumScore: vector.MinimumScore}
	for _, entity := range vector.GetPopulation().GetEligibleEntities() {
		mapped, err := retrievalEntityFromProto(entity)
		if err != nil {
			return parsedVectorSpec{}, err
		}
		out.eligibleEntities = append(out.eligibleEntities, mapped)
	}
	policy, err := retrievalPolicyFromProto(vector.GetPolicy())
	if err != nil {
		return parsedVectorSpec{}, err
	}
	out.policy = policy
	switch query := vector.GetQuery().GetQueryInput().(type) {
	case *clientv1.VectorQueryInput_TypedVector:
		if query.TypedVector == nil || strings.TrimSpace(query.TypedVector.GetEmbeddingTypeId()) == "" || len(query.TypedVector.GetVectorFloat32Le()) == 0 {
			return parsedVectorSpec{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval request", "typed vector contract is required", nil)
		}
		out.typed, out.embeddingTypeID = query.TypedVector, strings.TrimSpace(query.TypedVector.GetEmbeddingTypeId())
	case *clientv1.VectorQueryInput_Text:
		if query.Text == nil || strings.TrimSpace(query.Text.GetQueryText()) == "" || strings.TrimSpace(query.Text.GetEmbeddingDefinitionVersionId()) == "" || strings.TrimSpace(query.Text.GetInferenceProfileVersionId()) == "" {
			return parsedVectorSpec{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval request", "natural-language query contract is required", nil)
		}
		contract, err := s.queries.ResolveManagedQueryContract(ctx, scope, definitionmodel.VersionID(query.Text.GetEmbeddingDefinitionVersionId()), query.Text.GetInferenceProfileVersionId())
		if err != nil {
			return parsedVectorSpec{}, err
		}
		out.text, out.embeddingTypeID = query.Text, string(contract.Type.ID)
	default:
		return parsedVectorSpec{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval request", "exactly one typed-vector or natural-language query is required", nil)
	}
	return out, nil
}

func (p parsedVectorSpec) executeRequest(scope indexservice.Scope, principalID, authSessionID string, revision uint64) retrievalservice.ExecuteRequest {
	return retrievalservice.ExecuteRequest{Scope: scope, PrincipalID: principalID, AuthSessionID: authSessionID, DataRevision: revision, IndexID: indexmodel.IndexID(p.indexID), IndexVersionID: indexmodel.IndexVersionID(p.indexVersionID), DefinitionVersionIDs: append([]string(nil), p.definitionVersionIDs...), EmbeddingTypeID: p.embeddingTypeID, EligibleEntities: append([]retrievalmodel.EntityRef(nil), p.eligibleEntities...), Limit: p.limit, MinimumScore: p.minimumScore, Policy: p.policy}
}

func (p parsedVectorSpec) queryInput(scope indexservice.Scope, principalID, requestID string, revision uint64, security retrievalmodel.SecurityBinding) retrievalservice.QueryEmbeddingInput {
	input := retrievalservice.QueryEmbeddingInput{Scope: scope, DataRevision: revision, PrincipalID: principalID, Security: security, RetrievalRequestID: strings.TrimSpace(requestID), BudgetContextID: strings.TrimSpace(requestID)}
	if p.typed != nil {
		input.EmbeddingTypeID = p.typed.GetEmbeddingTypeId()
		input.TypedVectorFloat32LE = append([]byte(nil), p.typed.GetVectorFloat32Le()...)
	} else if p.text != nil {
		input.QueryText = p.text.GetQueryText()
		input.EmbeddingDefinitionVersionID = definitionmodel.VersionID(p.text.GetEmbeddingDefinitionVersionId())
		input.InferenceProfileVersionID = p.text.GetInferenceProfileVersionId()
	}
	return input
}

func (s *RetrievalService) authorize(ctx context.Context, requested *commonv1.ResourceScope, capability string) (indexservice.Scope, principalIdentity, error) {
	principal, err := spaceUserPrincipalFromContext(ctx)
	if err != nil {
		return indexservice.Scope{}, principalIdentity{}, err
	}
	if requested == nil || strings.TrimSpace(requested.GetSpaceId()) == "" || strings.TrimSpace(requested.GetDomainId()) == "" {
		return indexservice.Scope{}, principalIdentity{}, status.Error(codes.InvalidArgument, "scope.space_id and scope.domain_id are required")
	}
	scope := indexservice.Scope{SpaceID: strings.TrimSpace(requested.GetSpaceId()), DomainID: strings.TrimSpace(requested.GetDomainId())}
	if _, err := s.spaces.GetVisibleDomain(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, ""); err != nil {
		return indexservice.Scope{}, principalIdentity{}, status.Error(codes.PermissionDenied, "retrieval scope is not authorized")
	}
	if err := s.spaces.AuthorizeDomainCapability(ctx, principal.PrincipalID, scope.SpaceID, scope.DomainID, principalservice.CanonicalCapability(capability)); err != nil {
		return indexservice.Scope{}, principalIdentity{}, status.Error(codes.PermissionDenied, "retrieval capability is not authorized")
	}
	return scope, principalIdentity{PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID}, nil
}

type principalIdentity struct {
	PrincipalID   string
	AuthSessionID string
}

func retrievalPageSize(value uint32) (uint32, error) {
	if value == 0 {
		return defaultRetrievalPageSize, nil
	}
	if value > maximumRetrievalPageSize {
		return 0, status.Error(codes.InvalidArgument, "page_size must not exceed 10000")
	}
	return value, nil
}

func retrievalPolicyFromProto(value *commonv1.RetrievalPolicy) (retrievalmodel.RetrievalPolicy, error) {
	out := retrievalmodel.RetrievalPolicy{}
	if value == nil {
		resolved, _, err := out.Resolve(nil)
		return resolved, err
	}
	switch value.GetFreshness() {
	case commonv1.FreshnessPolicy_FRESHNESS_POLICY_UNSPECIFIED:
	case commonv1.FreshnessPolicy_FRESHNESS_POLICY_CURRENT_ONLY:
		out.Freshness = retrievalmodel.FreshnessCurrentOnly
	case commonv1.FreshnessPolicy_FRESHNESS_POLICY_ALLOW_STALE:
		out.Freshness = retrievalmodel.FreshnessAllowStale
	default:
		return retrievalmodel.RetrievalPolicy{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval policy", "freshness policy is invalid", nil)
	}
	switch value.GetCoverage() {
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_UNSPECIFIED:
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_INDEX_ONLY:
		out.Coverage = retrievalmodel.CoverageIndexOnly
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_SNAPSHOT_COMPLETE:
		out.Coverage = retrievalmodel.CoverageSnapshotComplete
	case commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_WAIT_FOR_INDEX:
		out.Coverage = retrievalmodel.CoverageWaitForIndex
	default:
		return retrievalmodel.RetrievalPolicy{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval policy", "coverage policy is invalid", nil)
	}
	switch value.GetAccuracy() {
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_UNSPECIFIED:
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_EXACT:
		out.Accuracy = retrievalmodel.AccuracyExact
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_AUTO:
		out.Accuracy = retrievalmodel.AccuracyAuto
	case commonv1.AccuracyPolicy_ACCURACY_POLICY_APPROXIMATE:
		out.Accuracy = retrievalmodel.AccuracyApproximate
	default:
		return retrievalmodel.RetrievalPolicy{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval policy", "accuracy policy is invalid", nil)
	}
	switch value.GetPartialResults() {
	case commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_UNSPECIFIED:
	case commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_DISALLOW:
		out.PartialResults = retrievalmodel.PartialResultsDisallow
	case commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_ALLOW:
		out.PartialResults = retrievalmodel.PartialResultsAllow
	default:
		return retrievalmodel.RetrievalPolicy{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval policy", "partial-result policy is invalid", nil)
	}
	if budget := value.GetCoverageBudget(); budget != nil {
		mapped := retrievalmodel.CoverageBudget{}
		if budget.MaximumPendingRevisionSpan != nil {
			mapped.MaximumPendingRevisionSpan = budget.GetMaximumPendingRevisionSpan()
		}
		if budget.MaximumPendingExactVectors != nil {
			mapped.MaximumPendingExactVectors = budget.GetMaximumPendingExactVectors()
		}
		if budget.MaximumFullFallbackPopulation != nil {
			mapped.MaximumFullFallbackPopulation = budget.GetMaximumFullFallbackPopulation()
		}
		if budget.MaximumAuthoritativeVectorBytes != nil {
			mapped.MaximumAuthoritativeVectorBytes = budget.GetMaximumAuthoritativeVectorBytes()
		}
		if budget.MaximumWorkingMemoryBytes != nil {
			mapped.MaximumWorkingMemoryBytes = budget.GetMaximumWorkingMemoryBytes()
		}
		if budget.GetMaximumWait() != nil {
			if err := budget.GetMaximumWait().CheckValid(); err != nil {
				return retrievalmodel.RetrievalPolicy{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse retrieval policy", "maximum wait is invalid", err)
			}
			mapped.MaximumWait = budget.GetMaximumWait().AsDuration()
		}
		if budget.MaximumQueryLocalLexicalDocuments != nil {
			mapped.MaximumQueryLocalLexicalDocuments = budget.GetMaximumQueryLocalLexicalDocuments()
		}
		if budget.MaximumLexicalSourceBytes != nil {
			mapped.MaximumLexicalSourceBytes = budget.GetMaximumLexicalSourceBytes()
		}
		if budget.MaximumLexicalFallbackDocuments != nil {
			mapped.MaximumLexicalFallbackDocuments = budget.GetMaximumLexicalFallbackDocuments()
		}
		out.CoverageBudget = &mapped
	}
	resolved, budget, err := out.Resolve(nil)
	if err != nil {
		return retrievalmodel.RetrievalPolicy{}, err
	}
	resolved.CoverageBudget = &budget
	return resolved, nil
}

func retrievalPolicyToProto(value retrievalmodel.RetrievalPolicy) *commonv1.RetrievalPolicy {
	out := &commonv1.RetrievalPolicy{Freshness: commonv1.FreshnessPolicy_FRESHNESS_POLICY_CURRENT_ONLY, Coverage: commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_SNAPSHOT_COMPLETE, Accuracy: commonv1.AccuracyPolicy_ACCURACY_POLICY_EXACT, PartialResults: commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_DISALLOW}
	if value.Freshness == retrievalmodel.FreshnessAllowStale {
		out.Freshness = commonv1.FreshnessPolicy_FRESHNESS_POLICY_ALLOW_STALE
	}
	switch value.Coverage {
	case retrievalmodel.CoverageIndexOnly:
		out.Coverage = commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_INDEX_ONLY
	case retrievalmodel.CoverageWaitForIndex:
		out.Coverage = commonv1.IndexCoveragePolicy_INDEX_COVERAGE_POLICY_WAIT_FOR_INDEX
	}
	switch value.Accuracy {
	case retrievalmodel.AccuracyApproximate:
		out.Accuracy = commonv1.AccuracyPolicy_ACCURACY_POLICY_APPROXIMATE
	case retrievalmodel.AccuracyAuto:
		out.Accuracy = commonv1.AccuracyPolicy_ACCURACY_POLICY_AUTO
	}
	if value.PartialResults == retrievalmodel.PartialResultsAllow {
		out.PartialResults = commonv1.PartialResultPolicy_PARTIAL_RESULT_POLICY_ALLOW
	}
	if value.CoverageBudget != nil {
		budget := value.CoverageBudget
		out.CoverageBudget = &commonv1.CoverageBudget{MaximumPendingRevisionSpan: uint64Pointer(budget.MaximumPendingRevisionSpan), MaximumPendingExactVectors: uint64Pointer(budget.MaximumPendingExactVectors), MaximumFullFallbackPopulation: uint64Pointer(budget.MaximumFullFallbackPopulation), MaximumAuthoritativeVectorBytes: uint64Pointer(budget.MaximumAuthoritativeVectorBytes), MaximumWorkingMemoryBytes: uint64Pointer(budget.MaximumWorkingMemoryBytes), MaximumWait: durationpb.New(budget.MaximumWait), MaximumQueryLocalLexicalDocuments: uint64Pointer(budget.MaximumQueryLocalLexicalDocuments), MaximumLexicalSourceBytes: uint64Pointer(budget.MaximumLexicalSourceBytes), MaximumLexicalFallbackDocuments: uint64Pointer(budget.MaximumLexicalFallbackDocuments)}
	}
	return out
}

func uint64Pointer(value uint64) *uint64 { return &value }

func retrievalEntityFromProto(value *clientv1.RetrievalEntityRef) (retrievalmodel.EntityRef, error) {
	if value == nil || strings.TrimSpace(value.GetEntityId()) == "" {
		return retrievalmodel.EntityRef{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse eligible entity", "entity identity is required", nil)
	}
	out := retrievalmodel.EntityRef{ID: strings.TrimSpace(value.GetEntityId())}
	switch value.GetEntityKind() {
	case commonv1.EntityKind_ENTITY_KIND_NODE:
		out.Kind = "node"
	case commonv1.EntityKind_ENTITY_KIND_EDGE:
		out.Kind = "edge"
	default:
		return retrievalmodel.EntityRef{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "parse eligible entity", "entity kind is invalid", nil)
	}
	return out, nil
}

func retrievalEntityToProto(value retrievalmodel.EntityRef) *clientv1.RetrievalEntityRef {
	kind := commonv1.EntityKind_ENTITY_KIND_UNSPECIFIED
	if value.Kind == "node" {
		kind = commonv1.EntityKind_ENTITY_KIND_NODE
	} else if value.Kind == "edge" {
		kind = commonv1.EntityKind_ENTITY_KIND_EDGE
	}
	return &clientv1.RetrievalEntityRef{EntityKind: kind, EntityId: value.ID}
}

func executeResultToProto(domainID string, value retrievalmodel.ExecuteResult) *clientv1.ExecuteRetrievalResponse {
	results := make([]*clientv1.RetrievalResult, 0, len(value.Results))
	for _, result := range value.Results {
		item := &clientv1.RetrievalResult{Entity: retrievalEntityToProto(result.Entity), Score: result.Score, Rank: result.Rank, Freshness: retrievalFreshnessToProto(result.Freshness)}
		if len(result.Evidence) != 0 {
			item.VectorEvidence = retrievalVectorEvidenceToProto(result.Evidence[0])
		}
		results = append(results, item)
	}
	return &clientv1.ExecuteRetrievalResponse{Results: results, ReadEvidence: retrievalReadEvidenceToProto(domainID, value.Evidence), ExecutionStatistics: retrievalStatisticsToProto(value.Statistics)}
}

func materializedPageToProto(domainID string, page retrievalservice.MaterializedPage) *clientv1.ExecuteRetrievalResponse {
	response := executeResultToProto(domainID, retrievalmodel.ExecuteResult{Results: page.Results, Evidence: page.Evidence, Statistics: page.Statistics})
	if page.Next != nil {
		response.NextPage = &clientv1.RetrievalCursorEvidence{Token: page.Next.Token, ExpireTime: timestamppb.New(page.Next.ExpireTime)}
	}
	return response
}

func retrievalReadEvidenceToProto(domainID string, value retrievalmodel.ReadEvidence) *commonv1.RetrievalReadEvidence {
	paths := make([]*commonv1.RetrievalPathEvidence, 0, len(value.AccessPaths))
	for _, path := range value.AccessPaths {
		paths = append(paths, &commonv1.RetrievalPathEvidence{PathId: path.PathID, Kind: commonv1.RetrievalAccessPathKind_RETRIEVAL_ACCESS_PATH_KIND_VECTOR, IndexId: string(path.IndexID), IndexVersionId: string(path.IndexVersionID), IndexGenerationId: string(path.IndexGenerationID), BaseRevision: domainRevisionToProto(domainID, path.BaseRevision), SearchableRevision: domainRevisionToProto(domainID, path.SearchableRevision), DurableRevision: domainRevisionToProto(domainID, path.DurableRevision), Fallback: retrievalFallbackToProto(path.Fallback), MissingDerivedData: path.MissingDerivedData, OutstandingWork: path.OutstandingWork, Partial: path.Partial, Truncated: path.Truncated})
	}
	return &commonv1.RetrievalReadEvidence{RequestedRevision: domainRevisionToProto(domainID, value.RequestedRevision), ServedRevision: domainRevisionToProto(domainID, value.ServedRevision), VisibleRevision: domainRevisionToProto(domainID, value.VisibleRevision), AuthorizationRevision: opaqueDigest(value.AuthorizationRevision), SecurityPopulationId: string(value.SecurityPopulationID), SecurityPopulationVersionId: string(value.SecurityPopulationVersionID), RequestedPolicy: retrievalPolicyToProto(value.RequestedPolicy), AchievedPolicy: retrievalPolicyToProto(value.AchievedPolicy), AccessPaths: paths, Partial: value.Partial, Truncated: value.Truncated}
}

func retrievalStatisticsToProto(value retrievalmodel.ExecutionStatistics) *commonv1.RetrievalExecutionStatistics {
	return &commonv1.RetrievalExecutionStatistics{CandidatesExamined: value.CandidatesExamined, VectorsScored: value.VectorsScored, AuthoritativeVectorBytesRead: value.AuthoritativeVectorBytesRead, PendingRevisionsProcessed: value.PendingRevisionsProcessed, RetainedMemoryBytes: value.RetainedMemoryBytes, Elapsed: durationpb.New(value.Elapsed)}
}

func retrievalVectorEvidenceToProto(value retrievalmodel.VectorEvidence) *clientv1.VectorRetrievalEvidence {
	orientation := commonv1.MetricOrientation_METRIC_ORIENTATION_UNSPECIFIED
	if value.RawMetricOrientation == "HIGHER_IS_BETTER" {
		orientation = commonv1.MetricOrientation_METRIC_ORIENTATION_HIGHER_IS_BETTER
	} else if value.RawMetricOrientation == "LOWER_IS_BETTER" {
		orientation = commonv1.MetricOrientation_METRIC_ORIENTATION_LOWER_IS_BETTER
	}
	return &clientv1.VectorRetrievalEvidence{EmbeddingId: value.EmbeddingID, EmbeddingSetId: value.SetID, EmbeddingDefinitionVersionId: value.DefinitionVersionID, IndexId: string(value.IndexID), IndexVersionId: string(value.IndexVersionID), IndexGenerationId: string(value.IndexGenerationID), Metric: retrievalMetricToProto(value.Metric), RawMetricValue: value.RawMetricValue, RawMetricOrientation: orientation}
}

func retrievalMetricToProto(value indexmodel.Metric) commonv1.VectorMetric {
	switch value {
	case indexmodel.MetricCosine:
		return commonv1.VectorMetric_VECTOR_METRIC_COSINE
	case indexmodel.MetricInnerProduct:
		return commonv1.VectorMetric_VECTOR_METRIC_INNER_PRODUCT
	case indexmodel.MetricSquaredL2:
		return commonv1.VectorMetric_VECTOR_METRIC_SQUARED_L2
	default:
		return commonv1.VectorMetric_VECTOR_METRIC_UNSPECIFIED
	}
}

func retrievalFallbackToProto(value retrievalmodel.Fallback) commonv1.RetrievalFallback {
	switch value {
	case retrievalmodel.FallbackNone:
		return commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_NONE
	case retrievalmodel.FallbackPendingExactScan:
		return commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_PENDING_EXACT_SCAN
	case retrievalmodel.FallbackFullExactScan:
		return commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_FULL_EXACT_SCAN
	case retrievalmodel.FallbackAuthorizedExactScan:
		return commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_AUTHORIZED_EXACT_SCAN
	default:
		return commonv1.RetrievalFallback_RETRIEVAL_FALLBACK_UNSPECIFIED
	}
}

func retrievalFreshnessToProto(value derivedmodel.Freshness) commonv1.Freshness {
	switch string(value) {
	case "CURRENT":
		return commonv1.Freshness_FRESHNESS_CURRENT
	case "STALE":
		return commonv1.Freshness_FRESHNESS_STALE
	case "INVALID":
		return commonv1.Freshness_FRESHNESS_INVALID
	case "MISSING":
		return commonv1.Freshness_FRESHNESS_MISSING
	default:
		return commonv1.Freshness_FRESHNESS_UNSPECIFIED
	}
}

func retrievalOperator(id string, kind clientv1.RetrievalPlanOperatorKind) *clientv1.RetrievalPlanOperator {
	return &clientv1.RetrievalPlanOperator{OperatorId: id, Kind: kind}
}

func retrievalErrorEvidence(scope indexservice.Scope, request retrievalservice.ExecuteRequest) *commonv1.RetrievalErrorDetail {
	return &commonv1.RetrievalErrorDetail{RequestedCoverage: retrievalPolicyToProto(request.Policy).GetCoverage(), RequestedAccuracy: retrievalPolicyToProto(request.Policy).GetAccuracy(), IndexId: string(request.IndexID), IndexVersionId: string(request.IndexVersionID), RequestedRevision: domainRevisionToProto(scope.DomainID, request.DataRevision)}
}

func opaqueDigest(value string) []byte {
	if decoded, err := hex.DecodeString(strings.TrimSpace(value)); err == nil {
		return decoded
	}
	return []byte(strings.TrimSpace(value))
}
