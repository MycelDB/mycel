package client

import (
	"context"
	"testing"

	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

type countingQueryFacade struct {
	prepareCalls int
	explainCalls int
	executeCalls int
}

func (f *countingQueryFacade) Prepare(context.Context, queryengine.PlanningContext, querylogical.Statement) (queryengine.PreparedQuery, error) {
	f.prepareCalls++
	return queryengine.PreparedQuery{}, nil
}

func (f *countingQueryFacade) Explain(context.Context, queryengine.PlanningContext, querylogical.Statement) (querylogical.Diagnostics, error) {
	f.explainCalls++
	return querylogical.Diagnostics{}, nil
}

func (f *countingQueryFacade) Execute(context.Context, queryengine.ExecutionContext, queryengine.PreparedQuery) (querylogical.Result, error) {
	f.executeCalls++
	return querylogical.Result{}, nil
}

func TestTransactionLocalRetrievalRejectedBeforeQueryEngineEffects(t *testing.T) {
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	graphSvc := NewGraphService(fixture.sessions, fixture.graphs)
	queryEngine := &countingQueryFacade{}
	service := NewQueryService(fixture.sessions, fixture.spaces).WithQueryEngine(queryEngine)
	queries := []string{
		"MATCH (n:Note) SEARCH n USING LEXICAL INDEX 'notes' QUERY TEXT $query TOP $top AS hit RETURN n, SCORE(hit) AS score",
		"MATCH (n:Note) SEARCH n USING VECTOR INDEX 'note-vectors' QUERY TEXT $query TOP $top AS hit RETURN n, SCORE(hit) AS score",
		"MATCH (n:Note) SEARCH n USING PROFILE 'profile-1' PARAMETERS {query: $query} AS hit RETURN n, SCORE(hit) AS score",
	}
	params := map[string]*clientv1.QueryParameterValue{
		"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("needle")}},
		"top":   {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewNumberValue(10)}},
	}

	for _, withOverlay := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty overlay", true: "nonempty overlay"}[withOverlay], func(t *testing.T) {
			txID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
			if withOverlay {
				if _, err := graphSvc.CreateNode(fixture.ctx, &clientv1.CreateNodeRequest{TransactionId: txID, Node: &clientv1.NodeCreate{Labels: []string{"Note"}}}); err != nil {
					t.Fatal(err)
				}
			}
			for _, query := range queries {
				_, err := service.ExecuteGQL(fixture.ctx, &clientv1.ExecuteGQLRequest{TransactionId: txID, Query: query, Params: params})
				assertTransactionLocalRetrievalError(t, err)
			}
		})
	}
	if queryEngine.prepareCalls != 0 || queryEngine.executeCalls != 0 || queryEngine.explainCalls != 0 {
		t.Fatalf("query engine effects: prepare=%d execute=%d explain=%d", queryEngine.prepareCalls, queryEngine.executeCalls, queryEngine.explainCalls)
	}
}

func TestTransactionLocalRetrievalExplainIsSideEffectFree(t *testing.T) {
	fixture := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	queryEngine := &countingQueryFacade{}
	service := NewQueryService(fixture.sessions, fixture.spaces).WithQueryEngine(queryEngine)
	txID := fixture.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	queries := []string{"MATCH (n:Note) SEARCH n USING LEXICAL INDEX 'notes' QUERY TEXT $query TOP $top AS hit RETURN n, SCORE(hit) AS score", "MATCH (n:Note) SEARCH n USING PROFILE 'profile-1' PARAMETERS {query: $query} AS hit RETURN n, SCORE(hit) AS score"}
	params := map[string]*clientv1.QueryParameterValue{
		"query": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue("needle")}},
		"top":   {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewNumberValue(10)}},
	}
	for _, query := range queries {
		if _, err := service.ExplainGQL(fixture.ctx, &clientv1.ExplainGQLRequest{TransactionId: txID, Query: query, Params: params}); err != nil {
			t.Fatalf("ExplainGQL() error = %v", err)
		}
	}
	if queryEngine.explainCalls != len(queries) || queryEngine.prepareCalls != 0 || queryEngine.executeCalls != 0 {
		t.Fatalf("explain effects: prepare=%d execute=%d explain=%d", queryEngine.prepareCalls, queryEngine.executeCalls, queryEngine.explainCalls)
	}
}

func assertTransactionLocalRetrievalError(t *testing.T, err error) {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.FailedPrecondition {
		t.Fatalf("error = %v, want FAILED_PRECONDITION", err)
	}
	found := false
	for _, detail := range st.Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetDomain() == "myceldb.io" && info.GetReason() == "TRANSACTION_LOCAL_RETRIEVAL_UNSUPPORTED" {
			found = true
		}
	}
	if !found {
		t.Fatalf("error details = %+v", st.Details())
	}
}
