package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	inferencemodel "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalservice "github.com/myceldb/mycel/internal/retrieval/service"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
	profileservice "github.com/myceldb/mycel/internal/search/profile/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
)

type phase13ReferenceCandidate struct {
	id    string
	score float64
}

type phase13ReferenceRuntime struct {
	vectors    map[indexmodel.IndexID][]phase13ReferenceCandidate
	lexical    map[indexmodel.IndexID][]phase13ReferenceCandidate
	recheckErr error
}

func (r *phase13ReferenceRuntime) CaptureSecurityBinding(_ context.Context, request retrievalservice.ExecuteRequest) (uint64, retrievalmodel.SecurityBinding, error) {
	return request.DataRevision, phase13Security(request.Scope, request.PrincipalID, request.AuthSessionID), nil
}

func (r *phase13ReferenceRuntime) RecheckSecurityBinding(context.Context, retrievalmodel.SecurityBinding) error {
	return r.recheckErr
}

func (r *phase13ReferenceRuntime) ExecuteExact(_ context.Context, request retrievalservice.ExecuteRequest) (retrievalmodel.ExecuteResult, error) {
	candidates := phase13EligibleCandidates(r.vectors[request.IndexID], request.EligibleEntities)
	results := make([]retrievalmodel.SearchResult, 0, len(candidates))
	for position, candidate := range candidates {
		results = append(results, retrievalmodel.SearchResult{
			Entity: retrievalmodel.EntityRef{Kind: "node", ID: candidate.id}, Score: candidate.score, Rank: uint32(position + 1),
			Evidence: []retrievalmodel.VectorEvidence{{EmbeddingID: "embedding-" + candidate.id, SetID: "set-phase13", DefinitionVersionID: "definition-phase13", IndexID: request.IndexID, IndexVersionID: request.IndexVersionID, IndexGenerationID: "generation-phase13", Metric: indexmodel.MetricInnerProduct, RawMetricValue: candidate.score}},
		})
	}
	return phase13ExecuteResult(request.DataRevision, request.Policy, request.IndexID, request.IndexVersionID, retrievalmodel.AccessPathVector, results), nil
}

func (r *phase13ReferenceRuntime) ExecuteLexical(_ context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExecuteResult, error) {
	candidates := phase13EligibleCandidates(r.lexical[request.IndexID], request.EligibleEntities)
	results := make([]retrievalmodel.SearchResult, 0, len(candidates))
	for position, candidate := range candidates {
		evidence := &retrievalmodel.LexicalEvidence{DocumentID: "document-" + candidate.id, ProjectionID: "projection-phase13", IndexID: request.IndexID, IndexVersionID: request.IndexVersionID, IndexGenerationID: "generation-phase13", RankingAlgorithm: indexmodel.LexicalRankingBM25}
		results = append(results, retrievalmodel.SearchResult{Entity: retrievalmodel.EntityRef{Kind: "node", ID: candidate.id}, Score: candidate.score, Rank: uint32(position + 1), LexicalEvidence: evidence})
	}
	security := phase13Security(request.Scope, request.PrincipalID, request.AuthSessionID)
	result := phase13ExecuteResult(request.RequestedRevision, request.Policy, request.IndexID, request.IndexVersionID, retrievalmodel.AccessPathLexical, results)
	result.Evidence.AuthorizationRevision = security.AuthorizationRevision
	result.Evidence.SecurityPopulationID = security.SecurityPopulationID
	result.Evidence.SecurityPopulationVersionID = security.SecurityPopulationVersionID
	return retrievalservice.LexicalExecuteResult{Security: security, Result: result}, nil
}

func (r *phase13ReferenceRuntime) ExplainLexical(_ context.Context, request retrievalservice.LexicalExecuteRequest) (retrievalservice.LexicalExplainResult, error) {
	return retrievalservice.LexicalExplainResult{RequestedPolicy: request.Policy, ResolvedIndexID: request.IndexID, ResolvedIndexVersionID: request.IndexVersionID, ResolvedRanking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}}, nil
}

func phase13Security(scope indexservice.Scope, principalID, authSessionID string) retrievalmodel.SecurityBinding {
	return retrievalmodel.SecurityBinding{PrincipalID: principalID, AuthSessionID: authSessionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID, AuthorizationRevision: "authorization-phase13", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: "phase13-membership", Class: indexmodel.SecurityPopulationHomogeneous}
}

func phase13ExecuteResult(revision uint64, policy retrievalmodel.RetrievalPolicy, indexID indexmodel.IndexID, versionID indexmodel.IndexVersionID, kind retrievalmodel.AccessPathKind, results []retrievalmodel.SearchResult) retrievalmodel.ExecuteResult {
	return retrievalmodel.ExecuteResult{Results: results, Evidence: retrievalmodel.ReadEvidence{RequestedRevision: revision, ServedRevision: revision, VisibleRevision: revision, AuthorizationRevision: "authorization-phase13", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", RequestedPolicy: policy, AchievedPolicy: policy, AccessPaths: []retrievalmodel.PathEvidence{{PathID: "phase13-" + string(kind), Kind: kind, IndexID: indexID, IndexVersionID: versionID, IndexGenerationID: "generation-phase13", BaseRevision: revision, SearchableRevision: revision, DurableRevision: revision}}}, Statistics: retrievalmodel.ExecutionStatistics{CandidatesExamined: uint64(len(results)), VectorsScored: uint64(len(results)), PostingsDecoded: uint64(len(results))}}
}

func phase13EligibleCandidates(input []phase13ReferenceCandidate, eligible []retrievalmodel.EntityRef) []phase13ReferenceCandidate {
	allowed := map[string]struct{}{}
	for _, entity := range eligible {
		allowed[entity.ID] = struct{}{}
	}
	out := make([]phase13ReferenceCandidate, 0, len(input))
	for _, candidate := range input {
		if len(allowed) != 0 {
			if _, ok := allowed[candidate.id]; !ok {
				continue
			}
		}
		out = append(out, candidate)
	}
	return out
}

type phase13IndexCatalog struct {
	indexes  map[indexmodel.IndexID]indexmodel.Index
	versions map[indexmodel.IndexVersionID]indexmodel.Version
}

func (c phase13IndexCatalog) GetIndex(_ context.Context, _ indexservice.Scope, id indexmodel.IndexID, _ uint64) (indexmodel.Index, uint64, error) {
	value, ok := c.indexes[id]
	if !ok {
		return indexmodel.Index{}, 0, indexservice.ErrNotFound
	}
	return value, value.Revision, nil
}

func (c phase13IndexCatalog) GetVersion(_ context.Context, _ indexservice.Scope, id indexmodel.IndexVersionID, _ uint64) (indexmodel.Version, uint64, error) {
	value, ok := c.versions[id]
	if !ok {
		return indexmodel.Version{}, 0, indexservice.ErrNotFound
	}
	return value, value.Revision, nil
}

type phase13ProfileResolver struct {
	roots    map[profilemodel.ProfileID]profilemodel.Profile
	versions map[profilemodel.VersionID]profilemodel.Version
}

func (r phase13ProfileResolver) ResolveActiveVersion(_ context.Context, _ profileservice.Scope, profileID profilemodel.ProfileID, versionID profilemodel.VersionID, _ uint64) (profilemodel.Profile, profilemodel.Version, uint64, error) {
	root, ok := r.roots[profileID]
	if !ok {
		return profilemodel.Profile{}, profilemodel.Version{}, 0, profileservice.ErrNotFound
	}
	if versionID == "" {
		versionID = root.ActiveVersionID
	}
	version, ok := r.versions[versionID]
	if !ok || version.ProfileID != profileID {
		return profilemodel.Profile{}, profilemodel.Version{}, 0, profileservice.ErrNotFound
	}
	return root, version, version.Revision, nil
}

type phase13EmbeddingTypes struct{ value catalogmodel.EmbeddingType }

func (f phase13EmbeddingTypes) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return f.value, nil
}

type phase13Definitions struct{}

func (phase13Definitions) ResolveEmbeddingDefinitionVersion(context.Context, string, string, definitionmodel.VersionID) (definitionmodel.Version, error) {
	return definitionmodel.Version{}, nil
}

type phase13Inference struct{}

func (phase13Inference) GetInferenceProfileVersion(context.Context, inferencemodel.ResourceScope, string) (inferencemodel.InferenceProfileVersion, error) {
	return inferencemodel.InferenceProfileVersion{}, nil
}
func (phase13Inference) Resolve(context.Context, inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error) {
	return inferenceruntime.ResolveResult{}, nil
}
func (phase13Inference) Invoke(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	return inferenceruntime.InvokeResponse{}, nil
}

// TestPhase13DisposableDaemonExecutesReferenceWorkloadsAcrossProtocols runs the
// production RetrievalService and QueryService adapters over a disposable gRPC
// daemon. Deterministic fixture-backed index boundaries keep this a correctness
// contract rather than a performance or production-operability claim.
func TestPhase13DisposableDaemonExecutesReferenceWorkloadsAcrossProtocols(t *testing.T) {
	referencePath := filepath.Join("..", "..", "..", "search", "reference", "testdata", "retrieval_reference_v1.json")
	reference, err := os.ReadFile(referencePath)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(reference)
	if got, want := hex.EncodeToString(digest[:]), "991a4b75e85bd110e0f1e1f49c2e5f5404116c86b8f480f660c76930b430e3dd"; got != want {
		t.Fatalf("reference fixture sha256=%s want %s", got, want)
	}
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	logicalIDs := map[string]string{}
	for index, name := range []string{"A", "B", "C", "D", "d1", "d2", "d3", "g1", "g3", "n1", "n3", "mA", "mC"} {
		logicalIDs[name] = uuid.MustParse("00000000-0000-4000-8000-" + fmt.Sprintf("%012d", index+1)).String()
	}
	writeTx := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	graphAPI := NewGraphService(fixture.sessions, fixture.graphs)
	for name, id := range logicalIDs {
		labels := []string{"Note"}
		if name == "D" {
			labels = []string{"Page"}
		}
		if _, err := graphAPI.CreateNode(fixture.ctx, &clientv1.CreateNodeRequest{TransactionId: writeTx, Node: &clientv1.NodeCreate{NodeId: &id, Labels: labels}}); err != nil {
			t.Fatalf("create node %s: %v", name, err)
		}
	}
	for _, edge := range [][2]string{{"g1", "n1"}, {"g3", "n3"}, {"A", "mA"}, {"C", "mC"}} {
		if _, err := graphAPI.CreateEdge(fixture.ctx, &clientv1.CreateEdgeRequest{TransactionId: writeTx, Edge: &clientv1.EdgeCreate{FromNodeId: logicalIDs[edge[0]], ToNodeId: logicalIDs[edge[1]], Labels: []string{"RELATED"}}}); err != nil {
			t.Fatalf("create edge %v: %v", edge, err)
		}
	}
	if _, err := NewTransactionService(fixture.sessions, fixture.graphs, fixture.spaces).CommitTransaction(fixture.ctx, &clientv1.CommitTransactionRequest{TransactionId: writeTx}); err != nil {
		t.Fatal(err)
	}
	readTxID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
	principal, err := spaceUserPrincipalFromContext(fixture.ctx)
	if err != nil {
		t.Fatal(err)
	}
	readTx, err := fixture.sessions.GetTransaction(fixture.ctx, principal.PrincipalID, readTxID)
	if err != nil {
		t.Fatal(err)
	}

	typeID := uuid.NewString()
	typeFingerprint := "phase13-type-fingerprint"
	queries, err := retrievalservice.NewQueryEmbeddingResolver(phase13Definitions{}, phase13EmbeddingTypes{value: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "openai/text-embedding-3-small/v1", Dimensions: 3, StructuralFingerprint: typeFingerprint, Lifecycle: catalogmodel.LifecycleActive, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricInnerProduct, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true}}}, phase13Inference{})
	if err != nil {
		t.Fatal(err)
	}
	indexIDs := map[string]indexmodel.IndexID{}
	versionIDs := map[string]indexmodel.IndexVersionID{}
	catalog := phase13IndexCatalog{indexes: map[indexmodel.IndexID]indexmodel.Index{}, versions: map[indexmodel.IndexVersionID]indexmodel.Version{}}
	addIndex := func(name string, kind indexmodel.Kind) {
		indexID, versionID := indexmodel.IndexID(uuid.NewString()), indexmodel.IndexVersionID(uuid.NewString())
		indexIDs[name], versionIDs[name] = indexID, versionID
		root := indexmodel.Index{ID: indexID, SpaceID: readTx.SpaceID, DomainID: readTx.DomainID, Kind: kind, ActiveVersionID: versionID, Revision: uint64(readTx.BaseRevision)}
		version := indexmodel.Version{ID: versionID, IndexID: indexID, SpaceID: readTx.SpaceID, DomainID: readTx.DomainID, Kind: kind, Lifecycle: indexmodel.VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady, StructuralFingerprint: "phase13-" + name, SecurityPopulation: indexmodel.SecurityPopulationBinding{SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: "phase13-membership"}, Revision: uint64(readTx.BaseRevision)}
		if kind == indexmodel.KindVector {
			version.VectorConfiguration = indexmodel.VectorConfiguration{EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: typeFingerprint, Metric: indexmodel.MetricInnerProduct, PermittedAlgorithms: []indexmodel.Algorithm{indexmodel.AlgorithmFlat}, Dimensions: 3}
		} else {
			version.LexicalConfiguration = &indexmodel.LexicalConfiguration{DefaultRanking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}}
		}
		catalog.indexes[indexID], catalog.versions[versionID] = root, version
	}
	for _, name := range []string{"exact", "hybrid-vector", "mixed-vector"} {
		addIndex(name, indexmodel.KindVector)
	}
	for _, name := range []string{"lexical", "hybrid-lexical", "graph-lexical", "mixed-lexical"} {
		addIndex(name, indexmodel.KindLexical)
	}
	runtime := &phase13ReferenceRuntime{vectors: map[indexmodel.IndexID][]phase13ReferenceCandidate{
		indexIDs["exact"]:         {{logicalIDs["B"], 5.25}, {logicalIDs["A"], 2}, {logicalIDs["C"], 0}},
		indexIDs["hybrid-vector"]: {{logicalIDs["B"], 4}, {logicalIDs["D"], 3}, {logicalIDs["A"], 2}},
		indexIDs["mixed-vector"]:  {{logicalIDs["A"], 4}, {logicalIDs["B"], 3}, {logicalIDs["C"], 2}, {logicalIDs["D"], 1}},
	}, lexical: map[indexmodel.IndexID][]phase13ReferenceCandidate{
		indexIDs["lexical"]:        {{logicalIDs["d1"], 0.6462549902128865}, {logicalIDs["d2"], 0.5908617053374963}, {logicalIDs["d3"], 0}},
		indexIDs["hybrid-lexical"]: {{logicalIDs["A"], 3}, {logicalIDs["B"], 2}, {logicalIDs["C"], 1}},
		indexIDs["graph-lexical"]:  {{logicalIDs["g1"], 2}, {logicalIDs["g3"], 1}},
		indexIDs["mixed-lexical"]:  {{logicalIDs["B"], 4}, {logicalIDs["C"], 3}, {logicalIDs["A"], 2}, {logicalIDs["D"], 1}},
	}}
	continuations, err := retrievalservice.NewRetrievalContinuationManager(fixture.sessions)
	if err != nil {
		t.Fatal(err)
	}
	spaces := retrievalProfileAllowedSpaces{Module: fixture.spaces}
	resolver := phase13ProfileResolver{roots: map[profilemodel.ProfileID]profilemodel.Profile{}, versions: map[profilemodel.VersionID]profilemodel.Version{}}
	profileIDs := map[string]profilemodel.ProfileID{}
	addProfile := func(name string, paths []profilemodel.RetrievalPath, fusion []profilemodel.FusionInput, traversal *profilemodel.GraphTraversal, projection profilemodel.Projection) {
		profileID, profileVersionID := profilemodel.ProfileID(uuid.NewString()), profilemodel.VersionID(uuid.NewString())
		profileIDs[name] = profileID
		root := profilemodel.Profile{ID: profileID, SpaceID: readTx.SpaceID, DomainID: readTx.DomainID, ActiveVersionID: profileVersionID}
		version := profilemodel.Version{ID: profileVersionID, ProfileID: profileID, Version: 1, SpaceID: readTx.SpaceID, DomainID: readTx.DomainID, Parameters: []profilemodel.ParameterDefinition{{Name: "query", ValueType: "STRING", Required: true, MaximumLength: 1024}, {Name: "vector", ValueType: "TYPED_VECTOR", Required: false, EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: typeFingerprint}}, RetrievalPaths: paths, Projection: projection, Fusion: profilemodel.Fusion{Algorithm: profilemodel.FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: fusion, ResultLimit: 10}, Policy: retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}, Revision: uint64(readTx.BaseRevision)}
		if traversal != nil {
			version.GraphTraversals = []profilemodel.GraphTraversal{*traversal}
		}
		version = version.Normalized()
		resolver.roots[root.ID], resolver.versions[version.ID] = root, version
	}
	lexicalPath := func(id, index string) profilemodel.RetrievalPath {
		return profilemodel.RetrievalPath{ID: id, Stage: profilemodel.PathStageDiscovery, FailurePolicy: profilemodel.PathFailureRequired, Lexical: &profilemodel.LexicalPath{IndexID: indexIDs[index], IndexVersionID: versionIDs[index], QueryParameter: "query", Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}, CandidateLimit: 10}}
	}
	vectorPath := func(id, index string) profilemodel.RetrievalPath {
		return profilemodel.RetrievalPath{ID: id, Stage: profilemodel.PathStageDiscovery, FailurePolicy: profilemodel.PathFailureRequired, Vector: &profilemodel.VectorPath{IndexID: indexIDs[index], IndexVersionID: versionIDs[index], QueryVectorParameter: "vector", EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: typeFingerprint, CandidateLimit: 10}}
	}
	matched := profilemodel.Projection{Target: profilemodel.ProjectionMatchedEntity, Deduplicate: true}
	addProfile("hybrid", []profilemodel.RetrievalPath{lexicalPath("lexical", "hybrid-lexical"), vectorPath("vector", "hybrid-vector")}, []profilemodel.FusionInput{{PathID: "lexical", Weight: 0.6}, {PathID: "vector", Weight: 0.4}}, nil, matched)
	graphTraversal := profilemodel.GraphTraversal{ID: "expand", Role: profilemodel.GraphRoleExpansion, InputPathIDs: []string{"lexical"}, EdgeTypeID: uuid.NewString(), Direction: profilemodel.GraphDirectionOutgoing, MinimumDepth: 1, MaximumDepth: 1, TargetNodeTypeID: uuid.NewString(), MaximumExpandedEntities: 10, ResolvedEdgeLabels: []string{"RELATED"}, ResolvedTargetNodeLabels: []string{"Note"}}
	addProfile("graph", []profilemodel.RetrievalPath{lexicalPath("lexical", "graph-lexical")}, []profilemodel.FusionInput{{PathID: "lexical", Weight: 1}}, &graphTraversal, profilemodel.Projection{Target: profilemodel.ProjectionTraversalTarget, TraversalID: "expand", Deduplicate: true})
	mixedTraversal := graphTraversal
	mixedTraversal.ID = "filter"
	mixedTraversal.InputPathIDs = []string{"vector", "lexical"}
	addProfile("mixed", []profilemodel.RetrievalPath{vectorPath("vector", "mixed-vector"), lexicalPath("lexical", "mixed-lexical")}, []profilemodel.FusionInput{{PathID: "vector", Weight: 0.55}, {PathID: "lexical", Weight: 0.45}}, &mixedTraversal, profilemodel.Projection{Target: profilemodel.ProjectionTraversalTarget, TraversalID: "filter", Deduplicate: true})

	retrievalAPI, err := NewRetrievalService(runtime, queries, continuations, catalog, spaces, fixture.sessions)
	if err != nil {
		t.Fatal(err)
	}
	retrievalAPI.WithSearchProfiles(resolver, fixture.graphs)
	reader := &queryRetrievalReader{retrieval: runtime, lexical: runtime, queries: queries, indexes: catalog, profiles: retrievalAPI}
	queryAPI := NewQueryService(fixture.sessions, spaces).WithQueryEngine(queryengine.New(queryengine.Ports{Entities: fixture.graphs, Retrievals: reader})).WithIndexManager(catalog).WithSearchProfiles(retrievalAPI)

	listener := bufconn.Listen(4 << 20)
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(daemonauth.ContextWithPrincipal(ctx, daemonauth.Principal{PrincipalID: principal.PrincipalID, AuthSessionID: principal.AuthSessionID, Username: principal.Username}), req)
	}))
	clientv1.RegisterRetrievalServiceServer(server, retrievalAPI)
	clientv1.RegisterQueryServiceServer(server, queryAPI)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connection, err := grpc.DialContext(context.Background(), "bufnet", grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }), grpc.WithInsecure())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	retrievalClient, queryClient := clientv1.NewRetrievalServiceClient(connection), clientv1.NewQueryServiceClient(connection)
	scope := &commonv1.ResourceScope{SpaceId: readTx.SpaceID, DomainId: readTx.DomainID}
	read := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: readTx.DomainID, Revision: uint64(readTx.BaseRevision)}}}
	vectorBytes := []byte{0, 0, 128, 63, 0, 0, 0, 192, 0, 0, 0, 63}
	vectorParam := &clientv1.TypedQueryVector{EmbeddingTypeId: typeID, VectorFloat32Le: vectorBytes}

	t.Run("exact-vector", func(t *testing.T) {
		for run := 0; run < 2; run++ {
			direct, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: phase13VectorSpec(indexIDs["exact"], versionIDs["exact"], vectorParam), RetrievalRequestId: fmt.Sprintf("phase13-exact-%d", run), PageSize: 10})
			if err != nil {
				t.Fatal(err)
			}
			gql, err := queryClient.ExecuteGQL(context.Background(), &clientv1.ExecuteGQLRequest{TransactionId: readTxID, Query: "MATCH (n:Note) SEARCH n USING VECTOR INDEX '" + string(indexIDs["exact"]) + "' VERSION '" + string(versionIDs["exact"]) + "' QUERY VECTOR $vector TOP $top AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank", Params: map[string]*clientv1.QueryParameterValue{"vector": {Value: &clientv1.QueryParameterValue_TypedVector{TypedVector: vectorParam}}, "top": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewNumberValue(10)}}}, PageSize: 10})
			if err != nil {
				t.Fatal(err)
			}
			phase13AssertCrossProtocol(t, direct.GetResults(), gql.GetResult(), []string{logicalIDs["B"], logicalIDs["A"], logicalIDs["C"]}, []float64{5.25, 2, 0})
		}
		first, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: phase13VectorSpec(indexIDs["exact"], versionIDs["exact"], vectorParam), RetrievalRequestId: "phase13-exact-page", PageSize: 2})
		if err != nil {
			t.Fatal(err)
		}
		if len(first.GetResults()) != 2 || first.GetNextPage() == nil {
			t.Fatalf("first continuation page=%+v", first)
		}
		second, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, PageSize: 2, PageToken: first.GetNextPage().GetToken()})
		if err != nil {
			t.Fatal(err)
		}
		if len(second.GetResults()) != 1 || second.GetResults()[0].GetEntity().GetEntityId() != logicalIDs["C"] || second.GetNextPage() != nil {
			t.Fatalf("second continuation page=%+v", second)
		}
		tampered := append([]byte(nil), first.GetNextPage().GetToken()...)
		tampered[len(tampered)-1] ^= 0xff
		if _, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, PageSize: 2, PageToken: tampered}); err == nil {
			t.Fatal("tampered continuation token was accepted")
		}
		newPage := func(requestID string) *clientv1.ExecuteRetrievalResponse {
			page, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: phase13VectorSpec(indexIDs["exact"], versionIDs["exact"], vectorParam), RetrievalRequestId: requestID, PageSize: 2})
			if err != nil || page.GetNextPage() == nil {
				t.Fatalf("continuation setup response=%+v err=%v", page, err)
			}
			return page
		}
		expired := newPage("phase13-exact-expired")
		retained, err := fixture.sessions.InspectContinuation(context.Background(), expired.GetNextPage().GetToken())
		if err != nil {
			t.Fatal(err)
		}
		if err := fixture.sessions.DeleteContinuation(context.Background(), retained.ID); err != nil {
			t.Fatal(err)
		}
		if _, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, PageSize: 2, PageToken: expired.GetNextPage().GetToken()}); err == nil {
			t.Fatal("expired continuation state was accepted")
		}
		crossQuery := newPage("phase13-exact-cross-query")
		if _, err := retrievalClient.ExecuteSearchProfile(context.Background(), &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(profileIDs["hybrid"]), PageSize: 2, PageToken: crossQuery.GetNextPage().GetToken()}); err == nil {
			t.Fatal("cross-query continuation token was accepted")
		}
		crossScope := newPage("phase13-exact-cross-scope")
		otherScope := &commonv1.ResourceScope{SpaceId: scope.GetSpaceId(), DomainId: uuid.NewString()}
		if _, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: otherScope, ReadContext: read, PageSize: 2, PageToken: crossScope.GetNextPage().GetToken()}); err == nil {
			t.Fatal("cross-scope continuation token was accepted")
		}
		securityChanged := newPage("phase13-exact-security-change")
		runtime.recheckErr = retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "continue retrieval", "authorization revision changed", nil)
		_, securityErr := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, PageSize: 2, PageToken: securityChanged.GetNextPage().GetToken()})
		runtime.recheckErr = nil
		if securityErr == nil {
			t.Fatal("authorization-revision churn was accepted")
		}
		assertErrorInfoReason(t, securityErr, string(retrievalmodel.ReasonAuthorizationChanged))
	})
	t.Run("lexical", func(t *testing.T) {
		for run := 0; run < 2; run++ {
			direct, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: phase13LexicalSpec(indexIDs["lexical"], versionIDs["lexical"]), RetrievalRequestId: fmt.Sprintf("phase13-lexical-%d", run), PageSize: 10})
			if err != nil {
				t.Fatal(err)
			}
			gql, err := queryClient.ExecuteGQL(context.Background(), &clientv1.ExecuteGQLRequest{TransactionId: readTxID, Query: "MATCH (n:Note) SEARCH n USING LEXICAL INDEX '" + string(indexIDs["lexical"]) + "' VERSION '" + string(versionIDs["lexical"]) + "' QUERY TEXT $query TOP $top AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank", Params: map[string]*clientv1.QueryParameterValue{"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("graph")}}, "top": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewNumberValue(10)}}}, PageSize: 10})
			if err != nil {
				t.Fatal(err)
			}
			phase13AssertCrossProtocol(t, direct.GetResults(), gql.GetResult(), []string{logicalIDs["d1"], logicalIDs["d2"], logicalIDs["d3"]}, []float64{0.6462549902128865, 0.5908617053374963, 0})
		}
		first, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: phase13LexicalSpec(indexIDs["lexical"], versionIDs["lexical"]), RetrievalRequestId: "phase13-lexical-page", PageSize: 2})
		if err != nil || first.GetNextPage() == nil {
			t.Fatalf("lexical first page=%+v err=%v", first, err)
		}
		second, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, PageSize: 2, PageToken: first.GetNextPage().GetToken()})
		if err != nil || len(second.GetResults()) != 1 || second.GetResults()[0].GetEntity().GetEntityId() != logicalIDs["d3"] {
			t.Fatalf("lexical second page=%+v err=%v", second, err)
		}
	})
	profileParameters := map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("graph")}}, "vector": {Value: &clientv1.SearchProfileParameterValue_TypedVector{TypedVector: vectorParam}}}
	gqlParameters := map[string]*clientv1.QueryParameterValue{"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("graph")}}, "vector": {Value: &clientv1.QueryParameterValue_TypedVector{TypedVector: vectorParam}}}
	for _, workload := range []struct {
		name     string
		expected []string
		scores   []float64
	}{
		{name: "hybrid", expected: []string{logicalIDs["B"], logicalIDs["A"], logicalIDs["C"], logicalIDs["D"]}, scores: []float64{0.016234796404019036, 0.016185271922976842, 0.009523809523809523, 0.0064516129032258064}},
		{name: "graph", expected: []string{logicalIDs["n1"], logicalIDs["n3"]}},
		{name: "mixed", expected: []string{logicalIDs["mA"], logicalIDs["mC"]}},
	} {
		workload := workload
		t.Run(workload.name, func(t *testing.T) {
			for run := 0; run < 2; run++ {
				direct, err := retrievalClient.ExecuteSearchProfile(context.Background(), &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(profileIDs[workload.name]), Parameters: profileParameters, RetrievalRequestId: fmt.Sprintf("phase13-%s-%d", workload.name, run), PageSize: 10})
				if err != nil {
					t.Fatal(err)
				}
				gql, err := queryClient.ExecuteGQL(context.Background(), &clientv1.ExecuteGQLRequest{TransactionId: readTxID, Query: "MATCH (n) SEARCH n USING PROFILE '" + string(profileIDs[workload.name]) + "' PARAMETERS {query: $query, vector: $vector} AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank", Params: gqlParameters, PageSize: 10})
				if err != nil {
					t.Fatal(err)
				}
				phase13AssertCrossProtocol(t, direct.GetResults(), gql.GetResult(), workload.expected, workload.scores)
			}
			pageSize := uint32(1)
			if workload.name == "hybrid" {
				pageSize = 2
			}
			first, err := retrievalClient.ExecuteSearchProfile(context.Background(), &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(profileIDs[workload.name]), Parameters: profileParameters, RetrievalRequestId: "phase13-" + workload.name + "-page", PageSize: pageSize})
			if err != nil || first.GetNextPage() == nil {
				t.Fatalf("%s first page=%+v err=%v", workload.name, first, err)
			}
			second, err := retrievalClient.ExecuteSearchProfile(context.Background(), &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(profileIDs[workload.name]), PageSize: pageSize, PageToken: first.GetNextPage().GetToken()})
			if err != nil {
				t.Fatal(err)
			}
			paged := append(phase13ResultIDs(first.GetResults()), phase13ResultIDs(second.GetResults())...)
			if !slices.Equal(paged, workload.expected) {
				t.Fatalf("%s continuation ids=%v expected=%v", workload.name, paged, workload.expected)
			}
		})
	}

	t.Run("mutation-phases", func(t *testing.T) {
		mutationTx := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
		deltaOne, deltaTwo := uuid.NewString(), uuid.NewString()
		for _, nodeID := range []string{deltaOne, deltaTwo} {
			if _, err := graphAPI.CreateNode(fixture.ctx, &clientv1.CreateNodeRequest{TransactionId: mutationTx, Node: &clientv1.NodeCreate{NodeId: &nodeID, Labels: []string{"Delta"}}}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := graphAPI.UpdateNode(fixture.ctx, &clientv1.UpdateNodeRequest{TransactionId: mutationTx, Node: &clientv1.Node{NodeId: logicalIDs["A"], Labels: []string{"Note", "Updated"}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"labels"}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := graphAPI.DeleteNode(fixture.ctx, &clientv1.DeleteNodeRequest{TransactionId: mutationTx, NodeId: deltaOne}); err != nil {
			t.Fatal(err)
		}
		if _, err := NewTransactionService(fixture.sessions, fixture.graphs, fixture.spaces).CommitTransaction(fixture.ctx, &clientv1.CommitTransactionRequest{TransactionId: mutationTx}); err != nil {
			t.Fatal(err)
		}
		postMutationTxID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
		postMutationTx, err := fixture.sessions.GetTransaction(fixture.ctx, principal.PrincipalID, postMutationTxID)
		if err != nil {
			t.Fatal(err)
		}
		postRead := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: postMutationTx.DomainID, Revision: uint64(postMutationTx.BaseRevision)}}}
		direct, err := retrievalClient.ExecuteRetrieval(context.Background(), &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: postRead, Retrieval: phase13VectorSpec(indexIDs["exact"], versionIDs["exact"], vectorParam), RetrievalRequestId: "phase13-post-mutation", PageSize: 10})
		if err != nil {
			t.Fatal(err)
		}
		gql, err := queryClient.ExecuteGQL(context.Background(), &clientv1.ExecuteGQLRequest{TransactionId: postMutationTxID, Query: "MATCH (n:Note) SEARCH n USING VECTOR INDEX '" + string(indexIDs["exact"]) + "' VERSION '" + string(versionIDs["exact"]) + "' QUERY VECTOR $vector TOP $top AS hit RETURN n, SCORE(hit) AS score, RANK(hit) AS rank", Params: map[string]*clientv1.QueryParameterValue{"vector": {Value: &clientv1.QueryParameterValue_TypedVector{TypedVector: vectorParam}}, "top": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewNumberValue(10)}}}, PageSize: 10})
		if err != nil {
			t.Fatal(err)
		}
		phase13AssertCrossProtocol(t, direct.GetResults(), gql.GetResult(), []string{logicalIDs["B"], logicalIDs["A"], logicalIDs["C"]}, []float64{5.25, 2, 0})
	})
}

func phase13VectorSpec(indexID indexmodel.IndexID, versionID indexmodel.IndexVersionID, vector *clientv1.TypedQueryVector) *clientv1.RetrievalSpec {
	return &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Vector{Vector: &clientv1.VectorRetrievalSpec{Query: &clientv1.VectorQueryInput{QueryInput: &clientv1.VectorQueryInput_TypedVector{TypedVector: vector}}, Population: &clientv1.VectorPopulationSelector{IndexId: string(indexID), IndexVersionId: string(versionID)}, Limit: 10}}}
}

func phase13LexicalSpec(indexID indexmodel.IndexID, versionID indexmodel.IndexVersionID) *clientv1.RetrievalSpec {
	return &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Lexical{Lexical: &clientv1.LexicalRetrievalSpec{Expression: &commonv1.LexicalExpression{Expression: &commonv1.LexicalExpression_Term{Term: &commonv1.LexicalTermExpression{Value: "graph"}}}, Population: &clientv1.LexicalPopulationSelector{IndexId: string(indexID), IndexVersionId: string(versionID)}, Ranking: &commonv1.LexicalRankingConfiguration{Algorithm: commonv1.LexicalRankingAlgorithm_LEXICAL_RANKING_ALGORITHM_BM25}, Limit: 10}}}
}

func phase13ResultIDs(results []*clientv1.RetrievalResult) []string {
	out := make([]string, 0, len(results))
	for _, result := range results {
		out = append(out, result.GetEntity().GetEntityId())
	}
	return out
}

func phase13AssertCrossProtocol(t *testing.T, direct []*clientv1.RetrievalResult, query *clientv1.QueryResult, expected []string, expectedScores []float64) {
	t.Helper()
	if query == nil || len(direct) != len(expected) || len(query.GetRows()) != len(expected) {
		t.Fatalf("direct=%d query=%d expected=%d", len(direct), len(query.GetRows()), len(expected))
	}
	for index, expectedID := range expected {
		queryFields := query.GetRows()[index].GetFields()
		if direct[index].GetEntity().GetEntityId() != expectedID || queryFields["n"].GetNode().GetNodeId() != expectedID {
			t.Fatalf("rank %d direct=%s query=%s expected=%s", index+1, direct[index].GetEntity().GetEntityId(), queryFields["n"].GetNode().GetNodeId(), expectedID)
		}
		queryScore := queryFields["score"].GetScore().GetValue()
		if math.Abs(direct[index].GetScore()-queryScore) > 1e-15 {
			t.Fatalf("rank %d direct score=%0.18g query score=%0.18g", index+1, direct[index].GetScore(), queryScore)
		}
		if len(expectedScores) != 0 && math.Abs(direct[index].GetScore()-expectedScores[index]) > 1e-15 {
			t.Fatalf("rank %d score=%0.18g expected=%0.18g", index+1, direct[index].GetScore(), expectedScores[index])
		}
		if int(queryFields["rank"].GetRank().GetValue()) != index+1 || int(direct[index].GetRank()) != index+1 {
			t.Fatalf("rank evidence mismatch at %d", index+1)
		}
	}
}
