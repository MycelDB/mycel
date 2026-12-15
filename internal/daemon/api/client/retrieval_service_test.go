package client

import (
	"context"
	"fmt"
	"testing"
	"time"

	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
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
)

func TestRetrievalPolicyAccuracyRoundTripsApproximateAndAuto(t *testing.T) {
	for _, accuracy := range []retrievalmodel.AccuracyPolicy{retrievalmodel.AccuracyApproximate, retrievalmodel.AccuracyAuto} {
		mapped := retrievalPolicyToProto(retrievalmodel.RetrievalPolicy{Accuracy: accuracy})
		parsed, err := retrievalPolicyFromProto(mapped)
		if err != nil {
			t.Fatal(err)
		}
		if parsed.Accuracy != accuracy {
			t.Fatalf("accuracy round trip = %s, want %s", parsed.Accuracy, accuracy)
		}
	}
}

func TestRetrievalPolicyRoundTripsLexicalCoverageBudgets(t *testing.T) {
	policy := retrievalmodel.RetrievalPolicy{CoverageBudget: &retrievalmodel.CoverageBudget{
		MaximumQueryLocalLexicalDocuments: 500,
		MaximumLexicalSourceBytes:         1 << 20,
		MaximumLexicalFallbackDocuments:   1_000,
	}}
	mapped := retrievalPolicyToProto(policy)
	parsed, err := retrievalPolicyFromProto(mapped)
	if err != nil {
		t.Fatal(err)
	}
	budget := parsed.CoverageBudget
	if budget == nil || budget.MaximumQueryLocalLexicalDocuments != 500 || budget.MaximumLexicalSourceBytes != 1<<20 || budget.MaximumLexicalFallbackDocuments != 1_000 {
		t.Fatalf("coverage budget=%+v", budget)
	}
}

type retrievalAPITestExecutor struct {
	calls      int
	recheckErr error
}

func (f *retrievalAPITestExecutor) CaptureSecurityBinding(context.Context, retrievalservice.ExecuteRequest) (uint64, retrievalmodel.SecurityBinding, error) {
	f.calls++
	return 1, retrievalmodel.SecurityBinding{}, nil
}
func (f *retrievalAPITestExecutor) RecheckSecurityBinding(context.Context, retrievalmodel.SecurityBinding) error {
	f.calls++
	return f.recheckErr
}
func (f *retrievalAPITestExecutor) ExecuteExact(context.Context, retrievalservice.ExecuteRequest) (retrievalmodel.ExecuteResult, error) {
	f.calls++
	return retrievalmodel.ExecuteResult{}, nil
}

type retrievalAPITestLexicalExecutor struct {
	retrievalAPITestExecutor
	executeCalls   int
	explainCalls   int
	request        retrievalservice.LexicalExecuteRequest
	servedRevision uint64
	resultCount    int
}

func (f *retrievalAPITestLexicalExecutor) ExecuteLexical(_ context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExecuteResult, error) {
	f.executeCalls++
	f.request = request
	security := retrievalmodel.SecurityBinding{PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID, AuthorizationRevision: "authorization", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: "fingerprint", Class: indexmodel.SecurityPopulationHomogeneous}
	lexicalEvidence := &retrievalmodel.LexicalEvidence{
		DocumentID: "00000000-0000-4000-8000-000000000081", ProjectionID: "00000000-0000-4000-8000-000000000061",
		IndexID: request.IndexID, IndexVersionID: request.IndexVersionID, IndexGenerationID: "00000000-0000-4000-8000-000000000051",
		RankingAlgorithm: indexmodel.LexicalRankingBM25, MatchedLexicalFields: []string{"00000000-0000-4000-8000-000000000071"},
	}
	servedRevision := f.servedRevision
	if servedRevision == 0 {
		servedRevision = 7
	}
	count := f.resultCount
	if count == 0 {
		count = 1
	}
	results := make([]retrievalmodel.SearchResult, 0, count)
	for index := 1; index <= count; index++ {
		evidenceCopy := *lexicalEvidence
		evidenceCopy.DocumentID = fmt.Sprintf("00000000-0000-4000-8000-%012d", 80+index)
		results = append(results, retrievalmodel.SearchResult{Entity: retrievalmodel.EntityRef{Kind: "node", ID: fmt.Sprintf("00000000-0000-4000-8000-%012d", 90+index)}, Score: 1.25 / float64(index), Rank: uint32(index), LexicalEvidence: &evidenceCopy})
	}
	result := retrievalmodel.ExecuteResult{
		Results: results,
		Evidence: retrievalmodel.ReadEvidence{
			RequestedRevision: servedRevision, ServedRevision: servedRevision, VisibleRevision: servedRevision, AuthorizationRevision: security.AuthorizationRevision,
			SecurityPopulationID: security.SecurityPopulationID, SecurityPopulationVersionID: security.SecurityPopulationVersionID,
			RequestedPolicy: request.Policy, AchievedPolicy: request.Policy,
			AccessPaths: []retrievalmodel.PathEvidence{{PathID: "lexical-native-exact", Kind: retrievalmodel.AccessPathLexical, IndexID: request.IndexID, IndexVersionID: request.IndexVersionID, IndexGenerationID: "00000000-0000-4000-8000-000000000051", BaseRevision: servedRevision, SearchableRevision: servedRevision, DurableRevision: servedRevision, StatisticsRevision: servedRevision}},
		},
		Statistics: retrievalmodel.ExecutionStatistics{CandidatesExamined: 2, PostingsDecoded: 2},
	}
	return retrievalservice.LexicalExecuteResult{Security: security, Result: result}, nil
}

func (f *retrievalAPITestLexicalExecutor) ExplainLexical(_ context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExplainResult, error) {
	f.explainCalls++
	f.request = request
	return retrievalservice.LexicalExplainResult{Operators: []retrievalservice.LexicalPlanOperator{{ID: "term", Kind: retrievalservice.LexicalOperatorTermScan}, {ID: "score", Kind: retrievalservice.LexicalOperatorScore, InputIDs: []string{"term"}}}, RequestedPolicy: request.Policy, ResolvedIndexID: request.IndexID, ResolvedIndexVersionID: request.IndexVersionID, ResolvedRanking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}}, nil
}

type retrievalAPITestObserver struct {
	coveragePolicy string
	coverageState  string
	budgets        map[string]string
	lags           map[string]uint64
}

func (o *retrievalAPITestObserver) ObserveRetrievalCoverage(policy, state string) {
	o.coveragePolicy, o.coverageState = policy, state
}
func (o *retrievalAPITestObserver) ObserveRetrievalBudget(kind, outcome string) {
	if o.budgets == nil {
		o.budgets = map[string]string{}
	}
	o.budgets[kind] = outcome
}
func (o *retrievalAPITestObserver) SetRevisionLag(subsystem, kind string, lag uint64) {
	if o.lags == nil {
		o.lags = map[string]uint64{}
	}
	o.lags[subsystem+":"+kind] = lag
}

type retrievalAPITestQueries struct{ calls int }

func (f *retrievalAPITestQueries) NewExecution() *retrievalservice.QueryEmbeddingExecution {
	f.calls++
	return nil
}
func (f *retrievalAPITestQueries) ResolveManagedQueryContract(context.Context, indexservice.Scope, definitionmodel.VersionID, string) (retrievalservice.ManagedQueryEmbeddingContract, error) {
	f.calls++
	return retrievalservice.ManagedQueryEmbeddingContract{}, nil
}

type retrievalAPITestContinuations struct {
	inspectCalls   int
	binding        retrievalservice.ContinuationBinding
	page           retrievalservice.MaterializedPage
	retainCalls    int
	cursor         *retrievalservice.RetrievalContinuationCursor
	retainedResult retrievalmodel.ExecuteResult
}

func (f *retrievalAPITestContinuations) InspectBinding(context.Context, []byte) (retrievalservice.ContinuationBinding, error) {
	f.inspectCalls++
	return f.binding, nil
}
func (f *retrievalAPITestContinuations) RetainMaterializedOrder(_ context.Context, binding retrievalservice.ContinuationBinding, result retrievalmodel.ExecuteResult, _ uint32, _ time.Duration) (*retrievalservice.RetrievalContinuationCursor, error) {
	f.retainCalls++
	f.binding = binding
	f.retainedResult = result
	return f.cursor, nil
}
func (f *retrievalAPITestContinuations) PageMaterializedOrder(context.Context, retrievalservice.ContinuationBinding, []byte, uint32) (retrievalservice.MaterializedPage, error) {
	return f.page, nil
}

func assertErrorInfoReason(t *testing.T, err error, reason string) {
	t.Helper()
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok {
			if info.GetReason() != reason {
				t.Fatalf("reason=%q want %q", info.GetReason(), reason)
			}
			return
		}
	}
	t.Fatal("missing ErrorInfo")
}

type retrievalAPITestIndexes struct{}

func (retrievalAPITestIndexes) GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error) {
	return indexmodel.Index{}, 0, indexservice.ErrNotFound
}
func (retrievalAPITestIndexes) GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error) {
	return indexmodel.Version{}, 0, indexservice.ErrNotFound
}

type retrievalAPITestSpaces struct{ spaceservice.Manager }

func (retrievalAPITestSpaces) GetVisibleDomain(context.Context, string, string, string, string) (graphmodel.Domain, error) {
	return graphmodel.Domain{}, nil
}
func (retrievalAPITestSpaces) AuthorizeDomainCapability(context.Context, string, string, string, string) error {
	return nil
}

type retrievalAPITestSessions struct {
	sessionservice.Manager
	tx sessionmodel.GraphTransaction
}

func (f retrievalAPITestSessions) GetTransaction(context.Context, string, string) (sessionmodel.GraphTransaction, error) {
	return f.tx, nil
}

func TestPhase8LexicalRetrievalFailsExplicitlyUntilServingReadViewsAreEnabled(t *testing.T) {
	executor := &retrievalAPITestExecutor{}
	queries := &retrievalAPITestQueries{}
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	spec := &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Lexical{Lexical: &clientv1.LexicalRetrievalSpec{}}}
	_, err = service.ExecuteRetrieval(ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: "space-1", DomainId: "domain-1"}, Retrieval: spec, RetrievalRequestId: "request-1"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("ExecuteRetrieval() code=%s err=%v", status.Code(err), err)
	}
	assertErrorInfoReason(t, err, string(retrievalmodel.ReasonIndexNotReady))
	_, err = service.ExplainRetrieval(ctx, &clientv1.ExplainRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: "space-1", DomainId: "domain-1"}, Retrieval: spec})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("ExplainRetrieval() code=%s err=%v", status.Code(err), err)
	}
	assertErrorInfoReason(t, err, string(retrievalmodel.ReasonIndexNotReady))
	if executor.calls != 0 || queries.calls != 0 {
		t.Fatalf("unready lexical request reached execution: executor=%d queries=%d", executor.calls, queries.calls)
	}
}

func TestPhase8TypedLexicalExecuteAndExplain(t *testing.T) {
	executor := &retrievalAPITestLexicalExecutor{}
	queries := &retrievalAPITestQueries{}
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	observer := &retrievalAPITestObserver{}
	service.WithObservabilityObserver(observer)
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	spec := lexicalRetrievalAPITestSpec()
	response, err := service.ExecuteRetrieval(ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: "space-1", DomainId: "00000000-0000-4000-8000-000000000010"}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: "00000000-0000-4000-8000-000000000010", Revision: 7}}}, Retrieval: spec, RetrievalRequestId: "request-1"})
	if err != nil {
		t.Fatal(err)
	}
	if executor.executeCalls != 1 || queries.calls != 0 || executor.request.Expression == nil || executor.request.Expression.Kind != "TERM" {
		t.Fatalf("lexical execution=%d queries=%d request=%+v", executor.executeCalls, queries.calls, executor.request)
	}
	if len(response.GetResults()) != 1 || response.GetResults()[0].GetLexicalEvidence().GetLexicalDocumentId() == "" || response.GetResults()[0].GetVectorEvidence() != nil || response.GetReadEvidence().GetAccessPaths()[0].GetKind() != commonv1.RetrievalAccessPathKind_RETRIEVAL_ACCESS_PATH_KIND_LEXICAL || response.GetExecutionStatistics().GetPostingsDecoded() != 2 {
		t.Fatalf("response=%+v", response)
	}
	if observer.coveragePolicy != "strict" || observer.coverageState != "complete" || observer.budgets["candidates"] != "within" || observer.budgets["lexical_documents"] != "within" || observer.lags["lexical:searchable"] != 0 || observer.lags["retrieval:security"] != 0 {
		t.Fatalf("observer=%+v", observer)
	}
	explained, err := service.ExplainRetrieval(ctx, &clientv1.ExplainRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: "space-1", DomainId: "00000000-0000-4000-8000-000000000010"}, Retrieval: spec})
	if err != nil {
		t.Fatal(err)
	}
	if executor.explainCalls != 1 || len(explained.GetOperators()) != 2 || explained.GetOperators()[0].GetKind() != clientv1.RetrievalPlanOperatorKind_RETRIEVAL_PLAN_OPERATOR_KIND_LEXICAL_TERM_SCAN || explained.GetResolvedLexicalRanking().GetAlgorithm() != commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25 {
		t.Fatalf("explain=%+v calls=%d", explained, executor.explainCalls)
	}
}

func lexicalRetrievalAPITestSpec() *clientv1.RetrievalSpec {
	return &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Lexical{Lexical: &clientv1.LexicalRetrievalSpec{
		Expression: &commonv1.LexicalExpression{Expression: &commonv1.LexicalExpression_Term{Term: &commonv1.LexicalTermExpression{Value: "Graph"}}},
		Population: &clientv1.LexicalPopulationSelector{IndexId: "00000000-0000-4000-8000-000000000040", IndexVersionId: "00000000-0000-4000-8000-000000000050"},
		Ranking:    &commonv1.LexicalRankingConfiguration{Algorithm: commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25}, Limit: 10,
	}}}
}

func TestExecuteRetrievalRejectsReadWriteTransactionBeforeRetrievalWork(t *testing.T) {
	executor := &retrievalAPITestExecutor{}
	queries := &retrievalAPITestQueries{}
	continuations := &retrievalAPITestContinuations{}
	spaceID, domainID := "space-1", "domain-1"
	service, err := NewRetrievalService(executor, queries, continuations, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{tx: sessionmodel.GraphTransaction{ID: "tx-rw", PrincipalID: "principal-1", SpaceID: spaceID, DomainID: domainID, Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: 7}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	_, err = service.ExecuteRetrieval(ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: "tx-rw"}}, PageToken: []byte("opaque-page")})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ExecuteRetrieval() code=%s err=%v", status.Code(err), err)
	}
	if executor.calls != 0 || queries.calls != 0 || continuations.inspectCalls != 0 {
		t.Fatalf("retrieval work occurred before read-write rejection: executor=%d queries=%d continuation_inspects=%d", executor.calls, queries.calls, continuations.inspectCalls)
	}
	found := false
	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetDomain() == "myceldb.io" && info.GetReason() == "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED" {
			found = true
		}
	}
	if !found {
		t.Fatalf("structured transaction error details=%v", status.Convert(err).Details())
	}
}

func TestExecuteRetrievalContinuationNeedsNoRepeatedRetrievalSpec(t *testing.T) {
	executor := &retrievalAPITestExecutor{}
	queries := &retrievalAPITestQueries{}
	spaceID, domainID := "space-1", "domain-1"
	continuations := &retrievalAPITestContinuations{
		binding: retrievalservice.ContinuationBinding{
			Scope: indexservice.Scope{SpaceID: spaceID, DomainID: domainID}, PrincipalID: "principal-1", AuthSessionID: "auth-1", DataRevision: 7,
			Security:           retrievalmodel.SecurityBinding{PrincipalID: "principal-1", AuthSessionID: "auth-1", SpaceID: spaceID, DomainID: domainID, AuthorizationRevision: "security-1", SecurityPopulationID: "population-1", SecurityPopulationVersionID: "population-version-1", MembershipPolicyFingerprint: "fingerprint-1", Class: indexmodel.SecurityPopulationHomogeneous},
			SnapshotExpireTime: time.Now().UTC().Add(time.Minute),
		},
		page: retrievalservice.MaterializedPage{Results: []retrievalmodel.SearchResult{{Entity: retrievalmodel.EntityRef{Kind: "node", ID: "node-1"}, Score: 1}}, Evidence: retrievalmodel.ReadEvidence{RequestedRevision: 7, ServedRevision: 7, VisibleRevision: 7}},
	}
	service, err := NewRetrievalService(executor, queries, continuations, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	response, err := service.ExecuteRetrieval(ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID}, PageToken: []byte("opaque-page")})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetResults()) != 1 || response.GetResults()[0].GetEntity().GetEntityId() != "node-1" {
		t.Fatalf("response=%+v", response)
	}
	if executor.calls != 1 || queries.calls != 0 || continuations.inspectCalls != 1 {
		t.Fatalf("continuation work executor=%d queries=%d inspect=%d", executor.calls, queries.calls, continuations.inspectCalls)
	}
}

func TestExplainRetrievalReportsReadOnlyPreconditionWithoutExecution(t *testing.T) {
	executor := &retrievalAPITestExecutor{}
	queries := &retrievalAPITestQueries{}
	spaceID, domainID := "space-1", "domain-1"
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{tx: sessionmodel.GraphTransaction{ID: "tx-rw", PrincipalID: "principal-1", SpaceID: spaceID, DomainID: domainID, Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: 7}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	response, err := service.ExplainRetrieval(ctx, &clientv1.ExplainRetrievalRequest{
		Scope:       &commonv1.ResourceScope{SpaceId: spaceID, DomainId: domainID},
		ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: "tx-rw"}},
		Retrieval: &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Vector{Vector: &clientv1.VectorRetrievalSpec{
			Query:      &clientv1.VectorQueryInput{QueryInput: &clientv1.VectorQueryInput_TypedVector{TypedVector: &clientv1.TypedQueryVector{EmbeddingTypeId: "type-1", VectorFloat32Le: []byte{0, 0, 0, 0}}}},
			Population: &clientv1.VectorPopulationSelector{EmbeddingDefinitionVersionIds: []string{"definition-1"}}, Limit: 1,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetExecutableInSelectedTransaction() {
		t.Fatal("explain marked a read-write transaction executable")
	}
	if len(response.GetPreconditions()) == 0 || response.GetPreconditions()[0].GetCode() != "READ_ONLY_TRANSACTION_REQUIRED" || response.GetPreconditions()[0].GetSatisfied() {
		t.Fatalf("preconditions=%+v", response.GetPreconditions())
	}
	if executor.calls != 0 || queries.calls != 0 {
		t.Fatalf("explain executed retrieval/provider work: executor=%d queries=%d", executor.calls, queries.calls)
	}
}
