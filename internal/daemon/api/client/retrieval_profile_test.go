package client

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphquery "github.com/myceldb/mycel/internal/graph/query"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	inferencemodel "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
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
	edges          []graphmodel.Edge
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
	return append([]graphmodel.Edge(nil), f.edges...), "", graphquery.IndexedReadStats{EdgesLoaded: len(f.edges)}, nil
}

type retrievalProfileDefaultQueries struct{ retrievalAPITestQueries }

func (*retrievalProfileDefaultQueries) ResolveDefaultManagedQueryContract(context.Context, indexservice.Scope, definitionmodel.VersionID) (retrievalservice.ManagedQueryEmbeddingContract, error) {
	return retrievalservice.ManagedQueryEmbeddingContract{}, nil
}

type retrievalProfileEmbeddingTypes struct{ value catalogmodel.EmbeddingType }

func (f retrievalProfileEmbeddingTypes) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return f.value, nil
}

type retrievalProfileDefinitions struct{}

func (retrievalProfileDefinitions) ResolveEmbeddingDefinitionVersion(context.Context, string, string, definitionmodel.VersionID) (definitionmodel.Version, error) {
	return definitionmodel.Version{}, nil
}

type retrievalProfileInference struct{}

func (retrievalProfileInference) GetInferenceProfileVersion(context.Context, inferencemodel.ResourceScope, string) (inferencemodel.InferenceProfileVersion, error) {
	return inferencemodel.InferenceProfileVersion{}, nil
}
func (retrievalProfileInference) Resolve(context.Context, inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error) {
	return inferenceruntime.ResolveResult{}, nil
}
func (retrievalProfileInference) Invoke(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	return inferenceruntime.InvokeResponse{}, nil
}

type retrievalProfileVectorIndexes struct {
	index   indexmodel.Index
	version indexmodel.Version
}

func (f retrievalProfileVectorIndexes) GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error) {
	return f.index, 7, nil
}
func (f retrievalProfileVectorIndexes) GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error) {
	return f.version, 7, nil
}

type retrievalProfileDegradingLexicalExecutor struct {
	retrievalAPITestLexicalExecutor
	failedIndex indexmodel.IndexID
}

func (f *retrievalProfileDegradingLexicalExecutor) ExecuteLexical(ctx context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExecuteResult, error) {
	if request.IndexID == f.failedIndex {
		f.executeCalls++
		return retrievalservice.LexicalExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexNotReady, "execute optional profile path", "optional index is unavailable", nil)
	}
	return f.retrievalAPITestLexicalExecutor.ExecuteLexical(ctx, request)
}

type retrievalProfileVectorExecutor struct {
	captureCalls int
	executeCalls int
	recheckCalls int
	request      retrievalservice.ExecuteRequest
	entityID     string
}

func (f *retrievalProfileVectorExecutor) CaptureSecurityBinding(_ context.Context, request retrievalservice.ExecuteRequest) (uint64, retrievalmodel.SecurityBinding, error) {
	f.captureCalls++
	f.request = request
	return request.DataRevision, retrievalmodel.SecurityBinding{PrincipalID: request.PrincipalID, AuthSessionID: request.AuthSessionID, SpaceID: request.Scope.SpaceID, DomainID: request.Scope.DomainID, AuthorizationRevision: "authorization", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: "membership", Class: indexmodel.SecurityPopulationHomogeneous}, nil
}
func (f *retrievalProfileVectorExecutor) RecheckSecurityBinding(context.Context, retrievalmodel.SecurityBinding) error {
	f.recheckCalls++
	return nil
}
func (f *retrievalProfileVectorExecutor) ExecuteExact(_ context.Context, request retrievalservice.ExecuteRequest) (retrievalmodel.ExecuteResult, error) {
	f.executeCalls++
	f.request = request
	evidence := retrievalmodel.VectorEvidence{EmbeddingID: "embedding-1", SetID: "set-1", DefinitionVersionID: "definition-1", IndexID: request.IndexID, IndexVersionID: request.IndexVersionID, IndexGenerationID: "generation-1", Metric: indexmodel.MetricCosine, RawMetricValue: 0.9}
	security := retrievalmodel.SecurityBinding{AuthorizationRevision: "authorization", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111"}
	return retrievalmodel.ExecuteResult{Results: []retrievalmodel.SearchResult{{Entity: retrievalmodel.EntityRef{Kind: "node", ID: f.entityID}, Score: 0.9, Rank: 1, Evidence: []retrievalmodel.VectorEvidence{evidence}}}, Evidence: retrievalmodel.ReadEvidence{RequestedRevision: request.DataRevision, ServedRevision: request.DataRevision, VisibleRevision: request.DataRevision, AuthorizationRevision: security.AuthorizationRevision, SecurityPopulationID: security.SecurityPopulationID, SecurityPopulationVersionID: security.SecurityPopulationVersionID, RequestedPolicy: request.Policy, AchievedPolicy: request.Policy, AccessPaths: []retrievalmodel.PathEvidence{{PathID: "vector-exact", Kind: retrievalmodel.AccessPathVector, IndexID: request.IndexID, IndexVersionID: request.IndexVersionID, BaseRevision: request.DataRevision, SearchableRevision: request.DataRevision, DurableRevision: request.DataRevision}}}, Statistics: retrievalmodel.ExecutionStatistics{CandidatesExamined: 1, VectorsScored: 1, AuthoritativeVectorBytesRead: uint64(len(request.QueryVectorFloat32LE))}}, nil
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

func TestVectorProfileComposedAndGQLShareExecutionAndPlanSemantics(t *testing.T) {
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	writeID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	entityID := "00000000-0000-4000-8000-000000000091"
	if _, err := NewGraphService(fixture.sessions, fixture.graphs).CreateNode(fixture.ctx, &clientv1.CreateNodeRequest{TransactionId: writeID, Node: &clientv1.NodeCreate{NodeId: &entityID, Labels: []string{"Note"}}}); err != nil {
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
	typeID := uuid.NewString()
	typeFingerprint := "type-fingerprint"
	indexID, indexVersionID := indexmodel.IndexID(uuid.NewString()), indexmodel.IndexVersionID(uuid.NewString())
	typeItem := catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "openai/text-embedding-3-small/v1", Dimensions: 2, StructuralFingerprint: typeFingerprint, Lifecycle: catalogmodel.LifecycleActive, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true}}
	queries, err := retrievalservice.NewQueryEmbeddingResolver(retrievalProfileDefinitions{}, retrievalProfileEmbeddingTypes{value: typeItem}, retrievalProfileInference{})
	if err != nil {
		t.Fatal(err)
	}
	indexes := retrievalProfileVectorIndexes{index: indexmodel.Index{ID: indexID, SpaceID: tx.SpaceID, DomainID: tx.DomainID, Kind: indexmodel.KindVector, ActiveVersionID: indexVersionID}, version: indexmodel.Version{ID: indexVersionID, IndexID: indexID, SpaceID: tx.SpaceID, DomainID: tx.DomainID, Kind: indexmodel.KindVector, Lifecycle: indexmodel.VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady, VectorConfiguration: indexmodel.VectorConfiguration{EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: typeFingerprint, Metric: indexmodel.MetricCosine, PermittedAlgorithms: []indexmodel.Algorithm{indexmodel.AlgorithmFlat}, Dimensions: 2}}}
	root := profilemodel.Profile{ID: profilemodel.ProfileID(uuid.NewString()), SpaceID: tx.SpaceID, DomainID: tx.DomainID, ActiveVersionID: profilemodel.VersionID(uuid.NewString())}
	version := profilemodel.Version{ID: root.ActiveVersionID, ProfileID: root.ID, Version: 1, SpaceID: tx.SpaceID, DomainID: tx.DomainID, Parameters: []profilemodel.ParameterDefinition{{Name: "vector", ValueType: "TYPED_VECTOR", Required: true, EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: typeFingerprint}}, RetrievalPaths: []profilemodel.RetrievalPath{{ID: "vector", Stage: profilemodel.PathStageDiscovery, FailurePolicy: profilemodel.PathFailureRequired, Vector: &profilemodel.VectorPath{IndexID: indexID, IndexVersionID: indexVersionID, QueryVectorParameter: "vector", EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: typeFingerprint, CandidateLimit: 10}}}, Projection: profilemodel.Projection{Target: profilemodel.ProjectionMatchedEntity, Deduplicate: true}, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []profilemodel.FusionInput{{PathID: "vector", Weight: 1}}, ResultLimit: 10}, Policy: retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}}.Normalized()
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	executor := &retrievalProfileVectorExecutor{entityID: entityID}
	graph := &retrievalProfileQueryGraph{node: graphmodel.Node{ID: uuid.MustParse(entityID), DomainID: graphmodel.DomainID(uuid.MustParse(tx.DomainID)), Labels: []string{"Note"}}}
	spaces := retrievalProfileAllowedSpaces{Module: fixture.spaces}
	profiles, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, indexes, spaces, fixture.sessions)
	if err != nil {
		t.Fatal(err)
	}
	profiles.WithSearchProfiles(resolver, graph)
	vectorBytes := []byte{0, 0, 128, 63, 0, 0, 0, 0}
	profileParameters := map[string]*clientv1.SearchProfileParameterValue{"vector": {Value: &clientv1.SearchProfileParameterValue_TypedVector{TypedVector: &clientv1.TypedQueryVector{EmbeddingTypeId: typeID, VectorFloat32Le: vectorBytes}}}}
	read := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: tx.DomainID, Revision: uint64(tx.BaseRevision)}}}
	profileResponse, err := profiles.ExecuteSearchProfile(fixture.ctx, &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, SearchProfileId: string(root.ID), Parameters: profileParameters, RetrievalRequestId: "profile-vector", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	policy := retrievalPolicyToProto(version.Policy)
	composedSpec := &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Composed{Composed: &clientv1.ComposedRetrievalSpec{Paths: []*clientv1.ComposedRetrievalPath{{PathId: "vector", FailurePolicy: clientv1.ComposedRetrievalPathFailurePolicy_COMPOSED_RETRIEVAL_PATH_FAILURE_POLICY_REQUIRED, Retrieval: &clientv1.ComposedRetrievalPath_Vector{Vector: &clientv1.VectorRetrievalSpec{Query: &clientv1.VectorQueryInput{QueryInput: &clientv1.VectorQueryInput_TypedVector{TypedVector: &clientv1.TypedQueryVector{EmbeddingTypeId: typeID, VectorFloat32Le: vectorBytes}}}, Population: &clientv1.VectorPopulationSelector{IndexId: string(indexID), IndexVersionId: string(indexVersionID)}, Limit: 10, Policy: policy}}}}, Projection: &clientv1.ComposedRetrievalProjection{Target: clientv1.ComposedRetrievalProjectionTarget_COMPOSED_RETRIEVAL_PROJECTION_TARGET_MATCHED_ENTITY, Deduplicate: true}, Fusion: &clientv1.ComposedRetrievalFusion{Algorithm: clientv1.ComposedRetrievalFusionAlgorithm_COMPOSED_RETRIEVAL_FUSION_ALGORITHM_WEIGHTED_RECIPROCAL_RANK, ReciprocalRankConstant: 60, Inputs: []*clientv1.ComposedRetrievalFusionInput{{PathId: "vector", Weight: 1}}}, Limit: 10, Policy: policy}}}
	composedResponse, err := profiles.ExecuteRetrieval(fixture.ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, Retrieval: composedSpec, RetrievalRequestId: "composed-vector", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	reader := &queryRetrievalReader{retrieval: executor, queries: queries, indexes: indexes, profiles: profiles}
	engine := queryengine.New(queryengine.Ports{Entities: graph, Retrievals: reader})
	queryService := NewQueryService(fixture.sessions, spaces).WithQueryEngine(engine).WithSearchProfiles(profiles)
	gqlParameters := map[string]*clientv1.QueryParameterValue{"vector": {Value: &clientv1.QueryParameterValue_TypedVector{TypedVector: &clientv1.TypedQueryVector{EmbeddingTypeId: typeID, VectorFloat32Le: vectorBytes}}}}
	gqlResponse, err := queryService.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: "MATCH (n:Note) SEARCH n USING PROFILE '" + string(root.ID) + "' PARAMETERS {vector: $vector} AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank, EVIDENCE(hit) AS evidence", Params: gqlParameters, PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(profileResponse.GetResults()) != 1 || len(composedResponse.GetResults()) != 1 || gqlResponse.GetResult() == nil || len(gqlResponse.GetResult().GetRows()) != 1 {
		t.Fatalf("profile=%+v composed=%+v gql=%+v", profileResponse, composedResponse, gqlResponse)
	}
	profileResult, composedResult := profileResponse.GetResults()[0], composedResponse.GetResults()[0]
	gqlFields := gqlResponse.GetResult().GetRows()[0].GetFields()
	if profileResult.GetEntity().GetEntityId() != entityID || composedResult.GetEntity().GetEntityId() != entityID || gqlFields["n"].GetNode().GetNodeId() != entityID || profileResult.GetScore() != composedResult.GetScore() || gqlFields["score"].GetScore().GetValue() != profileResult.GetScore() || profileResult.GetRank() != composedResult.GetRank() || gqlFields["rank"].GetRank().GetValue() != profileResult.GetRank() {
		t.Fatalf("profile=%+v composed=%+v gql_fields=%+v", profileResult, composedResult, gqlFields)
	}
	gqlEvidence := gqlFields["evidence"].GetEvidence()
	if len(profileResult.GetPathEvidence()) != 1 || profileResult.GetPathEvidence()[0].GetVectorEvidence() == nil || len(composedResult.GetPathEvidence()) != 1 || composedResult.GetPathEvidence()[0].GetVectorEvidence() == nil || gqlEvidence == nil || len(gqlEvidence.GetPathEvidence()) != 1 || gqlEvidence.GetPathEvidence()[0].GetVectorEvidence() == nil || executor.executeCalls != 3 {
		t.Fatalf("profile=%+v composed=%+v gql_evidence=%+v execute=%d", profileResult, composedResult, gqlEvidence, executor.executeCalls)
	}
	profilePlan, err := profiles.ExplainSearchProfile(fixture.ctx, &clientv1.ExplainSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, SearchProfileId: string(root.ID), Parameters: profileParameters})
	if err != nil {
		t.Fatal(err)
	}
	composedPlan, err := profiles.ExplainRetrieval(fixture.ctx, &clientv1.ExplainRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, Retrieval: composedSpec})
	if err != nil {
		t.Fatal(err)
	}
	if len(profilePlan.GetOperators()) != len(composedPlan.GetOperators()) {
		t.Fatalf("profile operators=%+v composed operators=%+v", profilePlan.GetOperators(), composedPlan.GetOperators())
	}
	for index := range profilePlan.GetOperators() {
		if profilePlan.GetOperators()[index].GetOperatorId() != composedPlan.GetOperators()[index].GetOperatorId() || profilePlan.GetOperators()[index].GetKind() != composedPlan.GetOperators()[index].GetKind() {
			t.Fatalf("operator %d profile=%+v composed=%+v", index, profilePlan.GetOperators()[index], composedPlan.GetOperators()[index])
		}
	}
}

func TestGraphAssistedProfileComposedAndGQLShareExecutionAndPlanSemantics(t *testing.T) {
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	writeID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	targetID := "00000000-0000-4000-8000-000000000092"
	if _, err := NewGraphService(fixture.sessions, fixture.graphs).CreateNode(fixture.ctx, &clientv1.CreateNodeRequest{TransactionId: writeID, Node: &clientv1.NodeCreate{NodeId: &targetID, Labels: []string{"Note"}}}); err != nil {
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
	edgeTypeID, targetTypeID := uuid.New(), uuid.New()
	version.GraphTraversals = []profilemodel.GraphTraversal{{ID: "expand", Role: profilemodel.GraphRoleExpansion, InputPathIDs: []string{"lexical"}, EdgeTypeID: edgeTypeID.String(), Direction: profilemodel.GraphDirectionOutgoing, MinimumDepth: 1, MaximumDepth: 1, TargetNodeTypeID: targetTypeID.String(), MaximumExpandedEntities: 10, ResolvedEdgeLabels: []string{"RELATED"}, ResolvedTargetNodeLabels: []string{"Note"}}}
	version.Projection = profilemodel.Projection{Target: profilemodel.ProjectionTraversalTarget, TraversalID: "expand", Deduplicate: true}
	version = version.Normalized()
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	executor := &retrievalAPITestLexicalExecutor{servedRevision: uint64(tx.BaseRevision)}
	queries := &retrievalProfileDefaultQueries{}
	sourceID := "00000000-0000-4000-8000-000000000091"
	graph := &retrievalProfileQueryGraph{node: graphmodel.Node{ID: uuid.MustParse(targetID), DomainID: graphmodel.DomainID(uuid.MustParse(tx.DomainID)), Labels: []string{"Note"}}, edges: []graphmodel.Edge{{ID: uuid.New(), DomainID: graphmodel.DomainID(uuid.MustParse(tx.DomainID)), FromID: uuid.MustParse(sourceID), ToID: uuid.MustParse(targetID), Labels: []string{"RELATED"}}}}
	spaces := retrievalProfileAllowedSpaces{Module: fixture.spaces}
	indexes := &composedRetrievalTestIndexes{}
	profiles, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, indexes, spaces, fixture.sessions)
	if err != nil {
		t.Fatal(err)
	}
	profiles.WithSearchProfiles(resolver, graph).WithComposedRetrieval(composedRetrievalTestSchema{schema: schemamodel.DomainSchema{DomainID: graphmodel.DomainID(uuid.MustParse(tx.DomainID)), EdgeTypes: []schemamodel.EdgeType{{ID: schemamodel.EntityTypeID(edgeTypeID), Name: "RELATED", Labels: []string{"RELATED"}}}, NodeTypes: []schemamodel.NodeType{{ID: schemamodel.EntityTypeID(targetTypeID), Name: "Note", Labels: []string{"Note"}}}}}, graph)
	parameters := map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}
	read := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: tx.DomainID, Revision: uint64(tx.BaseRevision)}}}
	profileResponse, err := profiles.ExecuteSearchProfile(fixture.ctx, &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, SearchProfileId: string(root.ID), Parameters: parameters, RetrievalRequestId: "profile-graph", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	composedSpec := composedLexicalSpec()
	composedSpec.GetComposed().GraphTraversals = []*clientv1.ComposedRetrievalGraphTraversal{{TraversalId: "expand", Role: clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_EXPANSION, InputPathIds: []string{"lexical"}, EdgeTypeId: edgeTypeID.String(), Direction: clientv1.ComposedRetrievalGraphDirection_COMPOSED_RETRIEVAL_GRAPH_DIRECTION_OUTGOING, MinimumDepth: 1, MaximumDepth: 1, TargetNodeTypeId: targetTypeID.String(), MaximumExpandedEntities: 10}}
	composedSpec.GetComposed().Projection = &clientv1.ComposedRetrievalProjection{Target: clientv1.ComposedRetrievalProjectionTarget_COMPOSED_RETRIEVAL_PROJECTION_TARGET_TRAVERSAL_TARGET, TraversalId: "expand", Deduplicate: true}
	composedResponse, err := profiles.ExecuteRetrieval(fixture.ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, Retrieval: composedSpec, RetrievalRequestId: "composed-graph", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	reader := &queryRetrievalReader{retrieval: executor, lexical: executor, queries: queries, indexes: indexes, profiles: profiles}
	queryService := NewQueryService(fixture.sessions, spaces).WithQueryEngine(queryengine.New(queryengine.Ports{Entities: graph, Retrievals: reader})).WithSearchProfiles(profiles)
	gqlParameters := map[string]*clientv1.QueryParameterValue{"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}
	gqlText := "MATCH (n:Note) SEARCH n USING PROFILE '" + string(root.ID) + "' PARAMETERS {query: $query} AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank, EVIDENCE(hit) AS evidence"
	gqlResponse, err := queryService.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: gqlText, Params: gqlParameters, PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(profileResponse.GetResults()) != 1 || len(composedResponse.GetResults()) != 1 || gqlResponse.GetResult() == nil || len(gqlResponse.GetResult().GetRows()) != 1 {
		t.Fatalf("profile=%+v composed=%+v gql=%+v", profileResponse, composedResponse, gqlResponse)
	}
	profileResult, composedResult := profileResponse.GetResults()[0], composedResponse.GetResults()[0]
	gqlFields := gqlResponse.GetResult().GetRows()[0].GetFields()
	if profileResult.GetEntity().GetEntityId() != targetID || composedResult.GetEntity().GetEntityId() != targetID || gqlFields["n"].GetNode().GetNodeId() != targetID || profileResult.GetScore() != composedResult.GetScore() || gqlFields["score"].GetScore().GetValue() != profileResult.GetScore() {
		t.Fatalf("profile=%+v composed=%+v gql_fields=%+v", profileResult, composedResult, gqlFields)
	}
	for name, evidence := range map[string]*clientv1.RetrievalResultPathEvidence{"profile": profileResult.GetPathEvidence()[0], "composed": composedResult.GetPathEvidence()[0], "gql": gqlFields["evidence"].GetEvidence().GetPathEvidence()[0]} {
		if evidence.GetSourceEntity().GetEntityId() != sourceID || len(evidence.GetGraphEvidence()) != 1 || evidence.GetGraphEvidence()[0].GetTraversalId() != "expand" || evidence.GetGraphEvidence()[0].GetDepth() != 1 {
			t.Fatalf("%s evidence=%+v", name, evidence)
		}
	}
	profilePlan, err := profiles.ExplainSearchProfile(fixture.ctx, &clientv1.ExplainSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, SearchProfileId: string(root.ID), Parameters: parameters})
	if err != nil {
		t.Fatal(err)
	}
	composedPlan, err := profiles.ExplainRetrieval(fixture.ctx, &clientv1.ExplainRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: tx.SpaceID, DomainId: tx.DomainID}, ReadContext: read, Retrieval: composedSpec})
	if err != nil {
		t.Fatal(err)
	}
	if len(profilePlan.GetOperators()) != len(composedPlan.GetOperators()) {
		t.Fatalf("profile operators=%+v composed operators=%+v", profilePlan.GetOperators(), composedPlan.GetOperators())
	}
	for index := range profilePlan.GetOperators() {
		if profilePlan.GetOperators()[index].GetOperatorId() != composedPlan.GetOperators()[index].GetOperatorId() || profilePlan.GetOperators()[index].GetKind() != composedPlan.GetOperators()[index].GetKind() {
			t.Fatalf("operator %d profile=%+v composed=%+v", index, profilePlan.GetOperators()[index], composedPlan.GetOperators()[index])
		}
	}
	explained, err := queryService.ExplainGQL(fixture.ctx, &clientv1.ExplainGQLRequest{TransactionId: txID, Query: gqlText, Params: gqlParameters})
	if err != nil {
		t.Fatal(err)
	}
	for _, operator := range profileplan.Build(version) {
		want := "profile_" + string(operator.Kind) + ":" + operator.ID
		found := false
		for _, got := range explained.GetDiagnostics().GetOperators() {
			if got == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("missing %q in GQL operators %v", want, explained.GetDiagnostics().GetOperators())
		}
	}
}

func TestSearchProfileOptionalDegradationRequiresBothProfileAndPolicyAuthorization(t *testing.T) {
	root, version := retrievalProfileFixture()
	failedIndex := indexmodel.IndexID("00000000-0000-4000-8000-000000000041")
	version.RetrievalPaths = append(version.RetrievalPaths, profilemodel.RetrievalPath{ID: "optional", Stage: profilemodel.PathStageDiscovery, FailurePolicy: profilemodel.PathFailureAllowDegradation, Lexical: &profilemodel.LexicalPath{IndexID: failedIndex, IndexVersionID: "00000000-0000-4000-8000-000000000051", QueryParameter: "query", Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}, CandidateLimit: 10}})
	version.Fusion.Inputs = append(version.Fusion.Inputs, profilemodel.FusionInput{PathID: "optional", Weight: 1})
	version.Policy.PartialResults = retrievalmodel.PartialResultsAllow
	version = version.Normalized()
	executor := &retrievalProfileDegradingLexicalExecutor{failedIndex: failedIndex}
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	service, err := NewRetrievalService(executor, &retrievalAPITestQueries{}, &retrievalAPITestContinuations{}, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(resolver, &retrievalProfileTestGraph{})
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	request := &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: root.DomainID, Revision: 7}}}, SearchProfileId: string(root.ID), Parameters: map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}, RetrievalRequestId: "degraded", PageSize: 10}
	response, err := service.ExecuteSearchProfile(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if len(response.GetResults()) != 1 || executor.executeCalls != 2 || len(response.GetResults()[0].GetPathEvidence()) != 2 || response.GetResults()[0].GetPathEvidence()[0].GetPathId() != "lexical" || response.GetResults()[0].GetPathEvidence()[1].GetPathId() != "optional" || !response.GetResults()[0].GetPathEvidence()[1].GetDegraded() {
		t.Fatalf("response=%+v execute=%d", response, executor.executeCalls)
	}
	version.Policy.PartialResults = retrievalmodel.PartialResultsDisallow
	resolver.version = version.Normalized()
	if _, err := service.ExecuteSearchProfile(ctx, request); err == nil {
		t.Fatal("optional path degraded without partial-result authorization")
	}
	version.Policy.PartialResults = retrievalmodel.PartialResultsAllow
	version.RetrievalPaths[1].FailurePolicy = profilemodel.PathFailureRequired
	resolver.version = version.Normalized()
	_, err = service.ExecuteSearchProfile(ctx, request)
	if err == nil {
		t.Fatal("required lexical path failure did not fail the profile execution")
	}
	assertErrorInfoReason(t, err, string(retrievalmodel.ReasonIndexNotReady))
}

func TestSearchProfileFinalSecurityChangeFailsBeforeContinuationRetention(t *testing.T) {
	root, version := retrievalProfileFixture()
	executor := &retrievalAPITestLexicalExecutor{retrievalAPITestExecutor: retrievalAPITestExecutor{recheckErr: retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck profile", "authorization changed", nil)}}
	continuations := &retrievalAPITestContinuations{}
	service, err := NewRetrievalService(executor, &retrievalAPITestQueries{}, continuations, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(&retrievalProfileTestResolver{root: root, version: version}, &retrievalProfileTestGraph{})
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	_, err = service.ExecuteSearchProfile(ctx, &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: root.DomainID, Revision: 7}}}, SearchProfileId: string(root.ID), Parameters: map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}, RetrievalRequestId: "security-change", PageSize: 1})
	if err == nil || continuations.retainCalls != 0 || executor.executeCalls != 1 {
		t.Fatalf("err=%v retain=%d execute=%d", err, continuations.retainCalls, executor.executeCalls)
	}
}

func TestSearchProfileContinuationRejectsChangedAuthorizationWithoutProfileWork(t *testing.T) {
	root, version := retrievalProfileFixture()
	executor := &retrievalAPITestLexicalExecutor{retrievalAPITestExecutor: retrievalAPITestExecutor{recheckErr: retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "recheck cursor", "authorization changed", nil)}}
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	continuations := &retrievalAPITestContinuations{binding: retrievalservice.ContinuationBinding{Scope: indexservice.Scope{SpaceID: root.SpaceID, DomainID: root.DomainID}, PrincipalID: "principal-1", AuthSessionID: "auth-1", DataRevision: 7, AccessPathID: string(root.ID), IndexVersionID: string(version.ID), Security: retrievalmodel.SecurityBinding{PrincipalID: "principal-1", AuthSessionID: "auth-1", SpaceID: root.SpaceID, DomainID: root.DomainID}, SnapshotExpireTime: time.Now().Add(time.Minute)}}
	service, err := NewRetrievalService(executor, &retrievalAPITestQueries{}, continuations, retrievalAPITestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(resolver, &retrievalProfileTestGraph{})
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	_, err = service.ExecuteSearchProfile(ctx, &clientv1.ExecuteSearchProfileRequest{Scope: &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: root.DomainID, Revision: 7}}}, SearchProfileId: string(root.ID), SearchProfileVersionId: string(version.ID), PageSize: 1, PageToken: []byte("cursor")})
	if err == nil || continuations.inspectCalls != 1 || resolver.calls != 0 || executor.executeCalls != 0 {
		t.Fatalf("err=%v inspect=%d resolves=%d execute=%d", err, continuations.inspectCalls, resolver.calls, executor.executeCalls)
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
