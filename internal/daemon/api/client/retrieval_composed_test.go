package client

import (
	"context"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	profileplan "github.com/myceldb/mycel/internal/search/profile/plan"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

type composedRetrievalTestSchema struct{ schema schemamodel.DomainSchema }

func (f composedRetrievalTestSchema) GetDomainSchema(context.Context, graphmodel.DomainID) (schemamodel.DomainSchema, error) {
	return f.schema, nil
}

type composedRetrievalTestIndexes struct{ calls int }

func (f *composedRetrievalTestIndexes) GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error) {
	f.calls++
	return indexmodel.Index{ID: "00000000-0000-4000-8000-000000000040", ActiveVersionID: "00000000-0000-4000-8000-000000000050"}, 7, nil
}
func (f *composedRetrievalTestIndexes) GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error) {
	f.calls++
	return indexmodel.Version{ID: "00000000-0000-4000-8000-000000000050", IndexID: "00000000-0000-4000-8000-000000000040", Kind: indexmodel.KindLexical, Lifecycle: indexmodel.VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady}, 7, nil
}

func composedLexicalSpec() *clientv1.RetrievalSpec {
	return &clientv1.RetrievalSpec{Retrieval: &clientv1.RetrievalSpec_Composed{Composed: &clientv1.ComposedRetrievalSpec{
		Paths:      []*clientv1.ComposedRetrievalPath{{PathId: "lexical", FailurePolicy: clientv1.ComposedRetrievalPathFailurePolicy_COMPOSED_RETRIEVAL_PATH_FAILURE_POLICY_REQUIRED, Retrieval: &clientv1.ComposedRetrievalPath_Lexical{Lexical: lexicalRetrievalAPITestSpec().GetLexical()}}},
		Projection: &clientv1.ComposedRetrievalProjection{Target: clientv1.ComposedRetrievalProjectionTarget_COMPOSED_RETRIEVAL_PROJECTION_TARGET_MATCHED_ENTITY, Deduplicate: true},
		Fusion:     &clientv1.ComposedRetrievalFusion{Algorithm: clientv1.ComposedRetrievalFusionAlgorithm_COMPOSED_RETRIEVAL_FUSION_ALGORITHM_WEIGHTED_RECIPROCAL_RANK, ReciprocalRankConstant: 60, Inputs: []*clientv1.ComposedRetrievalFusionInput{{PathId: "lexical", Weight: 1}}},
		Limit:      10,
	}}}
}

func TestComposedAndProfileRetrievalShareExecutionAndPlanSemantics(t *testing.T) {
	executor := &retrievalAPITestLexicalExecutor{}
	queries := &retrievalAPITestQueries{}
	indexes := &composedRetrievalTestIndexes{}
	root, version := retrievalProfileFixture()
	root.SpaceID = "space-1"
	resolver := &retrievalProfileTestResolver{root: root, version: version}
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, indexes, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithSearchProfiles(resolver, &retrievalProfileTestGraph{})
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	scope := &commonv1.ResourceScope{SpaceId: root.SpaceID, DomainId: root.DomainID}
	read := &commonv1.ReadContext{Selector: &commonv1.ReadContext_ExactRevision{ExactRevision: &commonv1.DomainRevision{ConsistencyDomainId: root.DomainID, Revision: 7}}}
	composed, err := service.ExecuteRetrieval(ctx, &clientv1.ExecuteRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: composedLexicalSpec(), RetrievalRequestId: "composed-1", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	parameters := map[string]*clientv1.SearchProfileParameterValue{"query": {Value: &clientv1.SearchProfileParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("Graph")}}}
	profile, err := service.ExecuteSearchProfile(ctx, &clientv1.ExecuteSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(root.ID), Parameters: parameters, RetrievalRequestId: "profile-1", PageSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(composed.GetResults()) != 1 || len(profile.GetResults()) != 1 || composed.GetResults()[0].GetScore() != profile.GetResults()[0].GetScore() || composed.GetResults()[0].GetRank() != profile.GetResults()[0].GetRank() || len(composed.GetResults()[0].GetPathEvidence()) != 1 || len(profile.GetResults()[0].GetPathEvidence()) != 1 || composed.GetResults()[0].GetFusionEvidence().GetReciprocalRankConstant() != profile.GetResults()[0].GetFusionEvidence().GetReciprocalRankConstant() {
		t.Fatalf("composed=%+v profile=%+v", composed, profile)
	}
	composedPlan, err := service.ExplainRetrieval(ctx, &clientv1.ExplainRetrievalRequest{Scope: scope, ReadContext: read, Retrieval: composedLexicalSpec()})
	if err != nil {
		t.Fatal(err)
	}
	profilePlan, err := service.ExplainSearchProfile(ctx, &clientv1.ExplainSearchProfileRequest{Scope: scope, ReadContext: read, SearchProfileId: string(root.ID), Parameters: parameters})
	if err != nil {
		t.Fatal(err)
	}
	if len(composedPlan.GetOperators()) != len(profilePlan.GetOperators()) {
		t.Fatalf("operator counts composed=%d profile=%d", len(composedPlan.GetOperators()), len(profilePlan.GetOperators()))
	}
	for i := range composedPlan.GetOperators() {
		if composedPlan.GetOperators()[i].GetKind() != profilePlan.GetOperators()[i].GetKind() || composedPlan.GetOperators()[i].GetOperatorId() != profilePlan.GetOperators()[i].GetOperatorId() {
			t.Fatalf("operator %d composed=%+v profile=%+v", i, composedPlan.GetOperators()[i], profilePlan.GetOperators()[i])
		}
	}
}

func TestComposedCompilationPinsResolvedGraphBindings(t *testing.T) {
	root, _ := retrievalProfileFixture()
	edgeID, nodeID := uuid.New(), uuid.New()
	schema := schemamodel.DomainSchema{DomainID: graphmodel.DomainID(uuid.MustParse(root.DomainID)), EdgeTypes: []schemamodel.EdgeType{{ID: schemamodel.EntityTypeID(edgeID), Name: "RELATED", Labels: []string{"RELATED"}}}, NodeTypes: []schemamodel.NodeType{{ID: schemamodel.EntityTypeID(nodeID), Name: "Note", Labels: []string{"Note"}}}}
	service, err := NewRetrievalService(&retrievalAPITestLexicalExecutor{}, &retrievalAPITestQueries{}, &retrievalAPITestContinuations{}, &composedRetrievalTestIndexes{}, retrievalAPITestSpaces{}, retrievalAPITestSessions{})
	if err != nil {
		t.Fatal(err)
	}
	service.WithComposedRetrieval(composedRetrievalTestSchema{schema: schema}, &retrievalProfileTestGraph{})
	spec := composedLexicalSpec().GetComposed()
	spec.GraphTraversals = []*clientv1.ComposedRetrievalGraphTraversal{{TraversalId: "expand", Role: clientv1.ComposedRetrievalGraphRole_COMPOSED_RETRIEVAL_GRAPH_ROLE_EXPANSION, InputPathIds: []string{"lexical"}, EdgeTypeId: edgeID.String(), Direction: clientv1.ComposedRetrievalGraphDirection_COMPOSED_RETRIEVAL_GRAPH_DIRECTION_OUTGOING, MinimumDepth: 1, MaximumDepth: 2, TargetNodeTypeId: nodeID.String(), MaximumExpandedEntities: 10}}
	spec.Projection = &clientv1.ComposedRetrievalProjection{Target: clientv1.ComposedRetrievalProjectionTarget_COMPOSED_RETRIEVAL_PROJECTION_TARGET_TRAVERSAL_TARGET, TraversalId: "expand", Deduplicate: true}
	compiled, err := service.compileComposed(context.Background(), indexservice.Scope{SpaceID: "space-1", DomainID: root.DomainID}, 7, spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(compiled.version.GraphTraversals) != 1 || len(compiled.version.GraphTraversals[0].ResolvedEdgeLabels) != 1 || len(compiled.version.GraphTraversals[0].ResolvedTargetNodeLabels) != 1 {
		t.Fatalf("traversals=%+v", compiled.version.GraphTraversals)
	}
	seen := false
	for _, operator := range profileplan.Build(compiled.version) {
		if operator.Kind == profileplan.KindGraphExpansion {
			seen = true
		}
	}
	if !seen {
		t.Fatal("graph expansion operator missing")
	}
}

func TestComposedRetrievalRejectsReadWriteBeforeCompilationOrExecution(t *testing.T) {
	executor := &retrievalAPITestLexicalExecutor{}
	queries := &retrievalAPITestQueries{}
	indexes := &composedRetrievalTestIndexes{}
	sessions := retrievalAPITestSessions{tx: sessionmodel.GraphTransaction{ID: "tx-rw", PrincipalID: "principal-1", SpaceID: "space-1", DomainID: "domain-1", Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: 7}}
	service, err := NewRetrievalService(executor, queries, &retrievalAPITestContinuations{}, indexes, retrievalAPITestSpaces{}, sessions)
	if err != nil {
		t.Fatal(err)
	}
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{PrincipalID: "principal-1", AuthSessionID: "auth-1"})
	_, err = service.ExecuteRetrieval(ctx, &clientv1.ExecuteRetrievalRequest{Scope: &commonv1.ResourceScope{SpaceId: "space-1", DomainId: "domain-1"}, ReadContext: &commonv1.ReadContext{Selector: &commonv1.ReadContext_ReadOnlyTransactionId{ReadOnlyTransactionId: "tx-rw"}}, Retrieval: composedLexicalSpec(), RetrievalRequestId: "request"})
	if status.Code(err) != codes.FailedPrecondition || indexes.calls != 0 || executor.executeCalls != 0 || queries.calls != 0 {
		t.Fatalf("code=%s indexes=%d execute=%d queries=%d err=%v", status.Code(err), indexes.calls, executor.executeCalls, queries.calls, err)
	}
}
