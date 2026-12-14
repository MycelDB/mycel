package client

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileplan "github.com/myceldb/mycel/internal/search/profile/plan"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	spaceservice "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

type retrievalProfileAllowedSpaces struct{ *spaceservice.Module }

func (retrievalProfileAllowedSpaces) AuthorizeDomainCapability(context.Context, string, string, string, string) error {
	return nil
}

type retrievalProfileTestResolver struct {
	calls   int
	root    profilemodel.Profile
	version profilemodel.Version
}

func (f *retrievalProfileTestResolver) ResolveActiveVersion(context.Context, profileservice.Scope, profilemodel.ProfileID, profilemodel.VersionID, uint64) (profilemodel.Profile, profilemodel.Version, uint64, error) {
	f.calls++
	return f.root, f.version, 7, nil
}

type retrievalProfileTestGraph struct{ calls int }

type retrievalProfileQueryGraph struct {
	node           graphmodel.Node
	nodeReads      int
	adjacencyReads int
}

func (f *retrievalProfileQueryGraph) ReadViewIdentity(context.Context, sessionmodel.GraphTransaction) (string, error) {
	return "profile-view", nil
}
func (f *retrievalProfileQueryGraph) GetNode(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Node, error) {
	f.nodeReads++
	return f.node, nil
}
func (f *retrievalProfileQueryGraph) GetEdge(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Edge, error) {
	return graphmodel.Edge{}, nil
}
func (f *retrievalProfileQueryGraph) ScanNodes(context.Context, sessionmodel.GraphTransaction, graphquery.NodeScan) ([]graphmodel.Node, string, graphquery.IndexedReadStats, error) {
	return nil, "", graphquery.IndexedReadStats{}, nil
}
func (f *retrievalProfileQueryGraph) ListEdges(context.Context, sessionmodel.GraphTransaction, int, string) ([]graphmodel.Edge, string, error) {
	return nil, "", nil
}
func (f *retrievalProfileQueryGraph) ScanAdjacency(context.Context, sessionmodel.GraphTransaction, graphquery.AdjacencyScan) ([]graphmodel.Edge, string, graphquery.IndexedReadStats, error) {
	f.adjacencyReads++
	return nil, "", graphquery.IndexedReadStats{}, nil
}

type retrievalProfileDefaultQueries struct{ retrievalAPITestQueries }

func (*retrievalProfileDefaultQueries) ResolveDefaultManagedQueryContract(context.Context, indexservice.Scope, definitionmodel.VersionID) (retrievalservice.ManagedQueryEmbeddingContract, error) {
	return retrievalservice.ManagedQueryEmbeddingContract{}, nil
}

func (f *retrievalProfileTestGraph) GetNode(context.Context, sessionmodel.GraphTransaction, string) (graphmodel.Node, error) {
	f.calls++
	return graphmodel.Node{}, nil
}
func (f *retrievalProfileTestGraph) ScanAdjacency(context.Context, sessionmodel.GraphTransaction, graphquery.AdjacencyScan) ([]graphmodel.Edge, string, graphquery.IndexedReadStats, error) {
	f.calls++
	return nil, "", graphquery.IndexedReadStats{}, nil
}

func retrievalProfileFixture() (profilemodel.Profile, profilemodel.Version) {
	domainID := uuid.NewString()
	root := profilemodel.Profile{ID: profilemodel.ProfileID(uuid.NewString()), SpaceID: "space-1", DomainID: domainID, ActiveVersionID: profilemodel.VersionID(uuid.NewString())}
	version := profilemodel.Version{ID: root.ActiveVersionID, ProfileID: root.ID, Version: 1, SpaceID: root.SpaceID, DomainID: root.DomainID, Parameters: []profilemodel.ParameterDefinition{{Name: "query", ValueType: "STRING", Required: true, MaximumLength: 1024}}, RetrievalPaths: []profilemodel.RetrievalPath{{ID: "lexical", Stage: profilemodel.PathStageDiscovery, FailurePolicy: profilemodel.PathFailureRequired, Lexical: &profilemodel.LexicalPath{IndexID: indexmodel.IndexID("00000000-0000-4000-8000-000000000040"), IndexVersionID: indexmodel.IndexVersionID("00000000-0000-4000-8000-000000000050"), QueryParameter: "query", Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}, CandidateLimit: 10}}}, Projection: profilemodel.Projection{Target: profilemodel.ProjectionMatchedEntity, Deduplicate: true}, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []profilemodel.FusionInput{{PathID: "lexical", Weight: 1}}, ResultLimit: 10}, Policy: retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}}.Normalized()
	return root, version
}

func TestExecuteSearchProfileRejectsReadWriteBeforeProfileOrRetrievalWork(t *testing.T) {
	executor := &retrievalAPITestExecutor{}
	queries := &retrievalAPITestQueries{}
	root, version := retrievalProfileFixture()
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	graph := &retrievalProfileTestGraph{}
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{tx: sessionmodel.GraphTransaction{ID: "tx-rw", PrincipalID: "principal-1", SpaceID: root.SpaceID, DomainID: root.DomainID, Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: 7}})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(resolver, graph)
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	_, err = service.ExecuteSearchProfile(ctx, &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: "tx-rw"}}, SearchProfileId: string(root.ID), RetrievalRequestId: "request-1"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("code=%s err=%v", status.Code(err), err)
	}
	assertErrorInfoReason(t, err, "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED")
	if resolver.calls != 0 || executor.calls != 0 || queries.calls != 0 || graph.calls != 0 {
		t.Fatalf("work occurred resolver=%d executor=%d queries=%d graph=%d", resolver.calls, executor.calls, queries.calls, graph.calls)
	}
}

func TestGQLProfileSearchUsesSameImmutableProfileRuntime(t *testing.T) {
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	writeID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	if _, err := NewGraphService(fixture.sessions, fixture.graphs).CreateNode(fixture.ctx, &clientv1.CreateNodeRequest{TransactionId: writeID, Node: &clientv1.NodeCreate{Labels: []string{"Seed"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := NewTransactionService(fixture.sessions, fixture.graphs, fixture.spaces).CommitTransaction(fixture.ctx, &clientv1.CommitTransactionRequest{TransactionId: writeID}); err != nil {
		t.Fatal(err)
	}
	txID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
	principal, err := spaceUserPrincipalFromContext(fixture.ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := fixture.sessions.GetTransaction(fixture.ctx, principal.PrincipalID, txID)
	if err != nil {
		t.Fatal(err)
	}
	root, version := retrievalProfileFixture()
	root.SpaceID, root.DomainID = tx.SpaceID, tx.DomainID
	version.SpaceID, version.DomainID, version.ProfileID, version.ID = tx.SpaceID, tx.DomainID, root.ID, root.ActiveVersionID
	version = version.Normalized()
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	executor := &retrievalAPITestLexicalExecutor{servedRevision: uint64(tx.BaseRevision)}
	queries := &retrievalProfileDefaultQueries{}
	graph := &retrievalProfileQueryGraph{node: graphmodel.Node{ID: uuid.MustParse("00000000-0000-4000-8000-000000000091"), DomainID: graphmodel.DomainID(uuid.MustParse(tx.DomainID)), Labels: []string{"Note"}}}
	spaces := retrievalProfileAllowedSpaces{Module: fixture.spaces}
	profiles, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, spaces, fixture.sessions)
	if err != nil {
		t.Fatal(err)
	}
	profiles.WithSearchProfiles(resolver, graph)
	if profiles.lexical == nil {
		t.Fatal("profile lexical executor missing")
	}
	reader := &queryRetrievalReader{retrieval: executor, lexical: executor, queries: queries, indexes: retrievalAPITestIndexes{}, profiles: profiles}
	engine := queryengine.New(queryengine.Ports{Entities: graph, Retrievals: reader})
	service := NewQueryService(fixture.sessions, spaces).WithQueryEngine(engine).WithSearchProfiles(profiles)
	params := map[string]*clientv1.QueryParameterValue{"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}
	response, err := service.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: "MATCH (n:Note) SEARCH n USING PROFILE '" + string(root.ID) + "' PARAMETERS {query: $query} AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank, EVIDENCE(hit) AS evidence", Params: params, PageSize: 10})
	if err != nil {
		t.Fatalf("err=%v details=%+v execute=%d resolves=%d profile_lexical_nil=%v reader_lexical_nil=%v", err, status.Convert(err).Details(), executor.executeCalls, resolver.calls, profiles.lexical == nil, reader.lexical == nil)
	}
	if response.GetResult() == nil || len(response.GetResult().GetRows()) != 1 {
		t.Fatalf("response=%+v", response)
	}
	evidence := response.GetResult().GetRows()[0].GetFields()["evidence"].GetEvidence()
	if evidence == nil || evidence.GetSearchProfileId() != string(root.ID) || evidence.GetSearchProfileVersionId() != string(version.ID) || len(evidence.GetPathEvidence()) != 1 || evidence.GetFusionEvidence() == nil || executor.executeCalls != 1 || graph.nodeReads != 1 || graph.adjacencyReads != 0 || resolver.calls != 2 {
		t.Fatalf("response=%+v execute=%d node_reads=%d adjacency=%d resolves=%d", response, executor.executeCalls, graph.nodeReads, graph.adjacencyReads, resolver.calls)
	}
	bad := map[string]*clientv1.QueryParameterValue{"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewNumberValue(7)}}}
	if _, err := service.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: "MATCH (n:Note) SEARCH n USING PROFILE '" + string(root.ID) + "' PARAMETERS {query: $query} AS hit RETURN n", Params: bad}); status.Code(err) != codes.InvalidArgument || executor.executeCalls != 1 {
		t.Fatalf("invalid parameter err=%v execute=%d", err, executor.executeCalls)
	}
	explained, err := service.ExplainGQL(fixture.ctx, &clientv1.ExplainGQLRequest{TransactionId: txID, Query: "MATCH (n:Note) SEARCH n USING PROFILE '" + string(root.ID) + "' PARAMETERS {query: $query} AS hit RETURN n", Params: params})
	if err != nil {
		t.Fatal(err)
	}
	operators := explained.GetDiagnostics().GetOperators()
	for _, operator := range profileplan.Build(version) {
		want := "profile_" + string(operator.Kind) + ":" + operator.ID
		found := false
		for _, got := range operators {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing %q in operators %v", want, operators)
		}
	}
	if executor.executeCalls != 1 || graph.adjacencyReads != 0 {
		t.Fatalf("explain performed execution work: execute=%d adjacency=%d", executor.executeCalls, graph.adjacencyReads)
	}
}

func TestSearchProfileContinuationRechecksSecurityWithoutRerunningPaths(t *testing.T) {
	executor := &retrievalAPITestLexicalExecutor{resultCount: 2}
	queries := &retrievalAPITestQueries{}
	root, version := retrievalProfileFixture()
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	continuations := &retrievalAPITestContinuations{cursor: &retrievalservice.RetrievalContinuationCursor{Token: []byte("profile-token"), ExpireTime: time.Now().Add(time.Minute)}}
	service, err := NewRetrievalService(executor, queries, continuations, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(resolver, &retrievalProfileTestGraph{})
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	scope := &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}
	read := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: root.DomainID, Revision: 7}}}
	parameters := map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}
	first, err := service.ExecuteSearchProfile(ctx, &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(root.ID), SearchProfileVersionId: string(version.ID), Parameters: parameters, RetrievalRequestId: "request", PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if first.GetNextPage() == nil || len(continuations.retainedResult.Results) != 2 {
		t.Fatalf("first=%+v retained=%+v", first, continuations.retainedResult)
	}
	continuations.page = retrievalservice.MaterializedPage{Results: append([]retrievalmodel.SearchResult(nil), continuations.retainedResult.Results[1:]...), Evidence: continuations.retainedResult.Evidence, Statistics: continuations.retainedResult.Statistics}
	second, err := service.ExecuteSearchProfile(ctx, &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(root.ID), SearchProfileVersionId: string(version.ID), PageSize: 1, PageToken: first.GetNextPage().GetToken()})
	if err != nil {
		t.Fatal(err)
	}
	if len(second.GetResults()) != 1 || executor.executeCalls != 1 || queries.calls != 1 || resolver.calls != 1 || continuations.inspectCalls != 1 || executor.calls != 2 {
		t.Fatalf("second=%+v execute=%d query=%d resolve=%d inspect=%d rechecks=%d", second, executor.executeCalls, queries.calls, resolver.calls, continuations.inspectCalls, executor.calls)
	}
}

func TestExecuteAndExplainSearchProfileUseImmutableLexicalPlan(t *testing.T) {
	executor := &retrievalAPITestLexicalExecutor{}
	queries := &retrievalAPITestQueries{}
	root, version := retrievalProfileFixture()
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	graph := &retrievalProfileTestGraph{}
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(resolver, graph)
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	parameters := map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}
	request := &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: root.DomainID, Revision: 7}}}, SearchProfileId: string(root.ID), Parameters: parameters, RetrievalRequestId: "request-1", PageSize: 10}
	response, err := service.ExecuteSearchProfile(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if executor.executeCalls != 1 || queries.calls != 1 || graph.calls != 0 {
		t.Fatalf("calls lexical=%d queries=%d graph=%d", executor.executeCalls, queries.calls, graph.calls)
	}
	if response.GetSearchProfileVersionId() != string(version.ID) || len(response.GetResults()) != 1 || len(response.GetResults()[0].GetPathEvidence()) != 1 || response.GetResults()[0].GetPathEvidence()[0].GetPathId() != "lexical" || response.GetResults()[0].GetFusionEvidence().GetReciprocalRankConstant() != 60 {
		t.Fatalf("response=%+v", response)
	}
	explained, err := service.ExplainSearchProfile(ctx, &clientv1.ExplainSearchProfileRequest{Scope: request.Scope, ReadContext: request.ReadContext, SearchProfileId: string(root.ID), Parameters: parameters})
	if err != nil {
		t.Fatal(err)
	}
	if !explained.GetExecutableInSelectedTransaction() || explained.GetResolvedSearchProfileVersionId() != string(version.ID) || len(explained.GetOperators()) < 4 {
		t.Fatalf("explain=%+v", explained)
	}
	if executor.executeCalls != 1 || executor.explainCalls != 0 || graph.calls != 0 {
		t.Fatalf("explain performed work lexical=%d explain=%d graph=%d", executor.executeCalls, executor.explainCalls, graph.calls)
	}
}
