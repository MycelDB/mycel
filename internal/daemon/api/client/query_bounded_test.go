package client

import (
	"context"
	"net"
	"slices"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/daemon/auth"
	derived "github.com/myceldb/mycel/internal/derived/model"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	queryengine "github.com/myceldb/mycel/internal/query/engine"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
)

func boundedQuery(ids ...string) *clientv1.GraphQuery {
	eq := &clientv1.Expr{Expr: &clientv1.Expr_PropertyEquals{PropertyEquals: &clientv1.PropertyEqualsExpr{Alias: "n", Name: "status", Value: structpb.NewStringValue("archived")}}}
	return &clientv1.GraphQuery{
		Match: &clientv1.GraphPattern{Start: &clientv1.NodePattern{Alias: "n", Labels: []string{"Document"}, NodeIds: ids}},
		Where: &clientv1.Expr{Expr: &clientv1.Expr_Not{Not: &clientv1.NotExpr{Expr: eq}}},
	}
}

func boundedQueryTestService(f domainPolicyClientAPIFixture) *QueryService {
	engine := queryengine.New(queryengine.Ports{NegationNodes: f.graphs})
	return NewQueryService(f.sessions, f.spaces).WithGraphManager(f.graphs).WithQueryEngine(engine)
}

func TestBoundedQueryWireSnapshotAndPagination(t *testing.T) {
	f := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	svc := boundedQueryTestService(f)
	listener := bufconn.Listen(1 << 20)
	// Use the fixture's authorized owner, but exercise real protobuf framing
	// and the generated RPC client and server dispatch. Authentication policy
	// and transaction isolation are exercised independently below.
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		p, _ := auth.PrincipalFromContext(f.ctx)
		return handler(auth.ContextWithPrincipal(ctx, p), req)
	}))
	clientv1.RegisterQueryServiceServer(server, svc)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///bounded-query-test", grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	wire := clientv1.NewQueryServiceClient(conn)
	graphAPI := NewGraphService(f.sessions, f.graphs).WithSpaceManager(f.spaces)
	txAPI := NewTransactionService(f.sessions, f.graphs, f.spaces)
	rw := clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE
	ro := clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY
	mut := f.beginTransaction(t, rw)
	create := func(tx string, props map[string]any) string {
		t.Helper()
		res, err := graphAPI.CreateNode(f.ctx, &clientv1.CreateNodeRequest{TransactionId: tx, Node: &clientv1.NodeCreate{Labels: []string{"Document"}, Properties: mustStruct(t, props)}})
		if err != nil {
			t.Fatal(err)
		}
		return res.GetNode().GetNodeId()
	}
	commit := func(tx string) {
		t.Helper()
		if _, err := txAPI.CommitTransaction(f.ctx, &clientv1.CommitTransactionRequest{TransactionId: tx}); err != nil {
			t.Fatal(err)
		}
	}
	first := create(mut, map[string]any{"status": "active"})
	second := create(mut, nil)
	archived := create(mut, map[string]any{"status": "archived"})
	commit(mut)
	pinned := f.beginTransaction(t, ro)
	caps, err := wire.GetQueryCapabilities(f.ctx, &clientv1.GetQueryCapabilitiesRequest{TransactionId: pinned})
	if err != nil || caps.GetBoundedPredicateNegation().GetMaxNodeIds() != 256 {
		t.Fatalf("capability = %v, %v", caps, err)
	}
	mut = f.beginTransaction(t, rw)
	if _, err := graphAPI.UpdateNode(f.ctx, &clientv1.UpdateNodeRequest{TransactionId: mut,
		Node:       &clientv1.Node{NodeId: first, Properties: mustStruct(t, map[string]any{"status": "archived"})},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"properties"}},
	}); err != nil {
		t.Fatal(err)
	}
	newer := create(mut, nil)
	commit(mut)

	query := boundedQuery(newer, second, archived, first)
	explain, err := wire.ExplainBoundedQuery(f.ctx, &clientv1.ExplainBoundedQueryRequest{TransactionId: pinned, Query: query})
	if d := explain.GetDiagnostics(); err != nil || d.GetPlan() != "BoundedNodeIDComplement" || d.GetFullScan() || d.GetNodeReadCalls() != 0 {
		t.Fatalf("explain = %v, %v", explain, err)
	}
	want := []string{first, second}
	slices.Sort(want)
	req := &clientv1.ExecuteBoundedQueryRequest{TransactionId: pinned, Query: query, PageSize: 1}
	a, err := wire.ExecuteBoundedQuery(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	assertBoundedRows(t, a.GetResult(), want[:1])
	if req.PageToken = a.GetResult().GetNextPageToken(); req.PageToken == "" {
		t.Fatal("missing continuation")
	}
	b, err := wire.ExecuteBoundedQuery(f.ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	assertBoundedRows(t, b.GetResult(), want[1:])
	if b.GetResult().GetNextPageToken() != "" {
		t.Fatal("unexpected continuation")
	}
	fresh := f.beginTransaction(t, ro)
	if _, err := wire.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: fresh, Query: query, PageToken: req.PageToken, PageSize: 1}); err == nil {
		t.Fatal("cross-transaction continuation accepted")
	}
	got, err := wire.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: fresh, Query: query})
	if err != nil {
		t.Fatal(err)
	}
	freshWant := []string{second, newer}
	slices.Sort(freshWant)
	assertBoundedRows(t, got.GetResult(), freshWant)

	// Same node anchor and predicate in structured and textual form.
	gql := "MATCH (n:Document) WHERE n.node_id = '" + first + "' AND NOT n.status = 'archived' RETURN n"
	g, err := wire.ExecuteGQL(f.ctx, &clientv1.ExecuteGQLRequest{TransactionId: pinned, Query: gql})
	if err != nil {
		t.Fatal(err)
	}
	structured, err := wire.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: pinned, Query: boundedQuery(first)})
	if err != nil || !proto.Equal(g.GetResult(), structured.GetResult()) || g.GetDiagnostics().GetPlan() != structured.GetDiagnostics().GetPlan() {
		t.Fatalf("GQL/structured mismatch: %v, %v (%v)", g, structured, err)
	}

	// A domain policy round trip must not resurrect a continuation. The
	// standalone daemon still uses its existing domain security revision.
	p, _ := auth.PrincipalFromContext(f.ctx)
	for _, mode := range []graph.DomainSearchMode{graph.DomainSearchModeDisabled, graph.DomainSearchModeNormal} {
		if _, err := f.spaces.UpdateDomain(f.ctx, p.PrincipalID, daemonspace.UpdateDomainInput{SpaceID: f.spaceID, DomainID: f.domainID, SearchMode: &mode}); err != nil {
			t.Fatal(err)
		}
	}
	if res, err := wire.ExecuteBoundedQuery(f.ctx, req); res != nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("continuation accepted after policy round trip: %v, %v", res, err)
	}
	req.PageToken = ""
	page, err := wire.ExecuteBoundedQuery(f.ctx, req)
	if err != nil || page.GetResult().GetNextPageToken() == "" {
		t.Fatalf("fresh continuation after policy change unavailable: %v", err)
	}
	req.PageToken = page.GetResult().GetNextPageToken()

	// Current security invalidation supersedes the pinned graph data and
	// invalidates an existing continuation rather than shifting its results.
	mut = f.beginTransaction(t, rw)
	write, err := f.sessions.GetTransaction(f.ctx, p.PrincipalID, mut)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.graphs.StageSecurityMutation(f.ctx, write, derived.SecurityOverlayMutation{
		Ref: derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: second, Kind: derived.DataKindEntity}, Action: derived.SecurityOverlayInvalidate,
	}); err != nil {
		t.Fatal(err)
	}
	commit(mut)
	if res, err := wire.ExecuteBoundedQuery(f.ctx, req); res != nil || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("continuation accepted after security change: %v, %v", res, err)
	}
	restarted, err := wire.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: pinned, Query: query})
	if err != nil {
		t.Fatal(err)
	}
	assertBoundedRows(t, restarted.GetResult(), []string{first})
}

func assertBoundedRows(t *testing.T, result *clientv1.QueryResult, ids []string) {
	t.Helper()
	got := make([]string, 0, len(result.GetRows()))
	for _, row := range result.GetRows() {
		got = append(got, row.GetFields()["n"].GetNode().GetNodeId())
	}
	if !slices.Equal(got, ids) {
		t.Fatalf("rows = %v, want %v", got, ids)
	}
}

func TestBoundedQueryRefusesUnsafeOrUnauthorizedRequests(t *testing.T) {
	f := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{})
	svc := boundedQueryTestService(f)
	ro := f.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
	rw := f.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	anchor := uuid.NewString()
	noAnchor := boundedQuery()
	noAnchor.Limit = 1 // CommonFolio-style label + exclusion, not a work bound.
	if result, err := svc.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: ro, Query: noAnchor}); result != nil || status.Code(err) != codes.Unimplemented {
		t.Fatalf("unanchored complement = %v, %v", result, err)
	}
	// A necessary positive tag alone is not an implemented bounded anchor;
	// do not mistake a read-only #187-style tag/status filter for support.
	noAnchor.Where = &clientv1.Expr{Expr: &clientv1.Expr_And{And: &clientv1.AndExpr{Exprs: []*clientv1.Expr{
		{Expr: &clientv1.Expr_HasTag{HasTag: &clientv1.HasTagExpr{Alias: "n", Tag: "project"}}}, noAnchor.Where,
	}}}}
	if explain, err := svc.ExplainBoundedQuery(f.ctx, &clientv1.ExplainBoundedQueryRequest{TransactionId: ro, Query: noAnchor}); err != nil || explain.GetDiagnostics().GetPlanKind() != "rejected" || explain.GetDiagnostics().GetFullScan() {
		t.Fatalf("tag-anchored CommonFolio-style filter = %v, %v", explain, err)
	}
	budgeted := boundedQuery(anchor, uuid.NewString())
	budgeted.MaxNodes = 1
	if _, err := svc.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: ro, Query: budgeted}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("insufficient candidate budget = %v", err)
	}
	if explain, err := svc.ExplainBoundedQuery(f.ctx, &clientv1.ExplainBoundedQueryRequest{TransactionId: ro, Query: budgeted}); err != nil || explain.GetDiagnostics().GetPlanKind() != "rejected" {
		t.Fatalf("insufficient budget explain = %v, %v", explain, err)
	}
	if _, err := svc.ExecuteGQLScript(f.ctx, &clientv1.ExecuteGQLScriptRequest{TransactionId: rw, Script: "INSERT (:Document {title: 'not staged'}); MATCH (n:Document) WHERE NOT n.title = 'archived' RETURN n"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("script containing later NOT = %v", err)
	}
	graphAPI := NewGraphService(f.sessions, f.graphs).WithSpaceManager(f.spaces)
	if listed, err := graphAPI.ListNodes(f.ctx, &clientv1.ListNodesRequest{TransactionId: rw}); err != nil || len(listed.GetNodes()) != 0 {
		t.Fatalf("script staged an earlier write: %v, %v", listed, err)
	}
	nested := boundedQuery(anchor)
	nested.Where = &clientv1.Expr{Expr: &clientv1.Expr_And{And: &clientv1.AndExpr{Exprs: []*clientv1.Expr{nested.Where, {Expr: &clientv1.Expr_Not{Not: &clientv1.NotExpr{}}}}}}}
	if _, err := svc.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: ro, Query: nested}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing nested child = %v", err)
	}
	unknown := boundedQuery(anchor)
	unknown.Where.GetNot().Expr = &clientv1.Expr{}
	unknown.Where.GetNot().Expr.ProtoReflect().SetUnknown([]byte{0x78, 0x01})
	if _, err := svc.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: ro, Query: unknown}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown nested child = %v", err)
	}
	if _, err := svc.ExecuteQuery(f.ctx, &clientv1.ExecuteQueryRequest{TransactionId: ro, Query: nested}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("legacy execute = %v", err)
	}
	if _, err := svc.ExplainQuery(f.ctx, &clientv1.ExplainQueryRequest{TransactionId: ro, Query: nested}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("legacy explain = %v", err)
	}
	if caps, err := svc.GetQueryCapabilities(f.ctx, &clientv1.GetQueryCapabilitiesRequest{TransactionId: rw}); err != nil || caps.GetBoundedPredicateNegation() != nil {
		t.Fatalf("read-write capability = %v, %v", caps, err)
	}
	if _, err := svc.ExecuteBoundedQuery(f.ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: rw, Query: boundedQuery(anchor)}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("read-write execute = %v", err)
	}
	other := auth.ContextWithPrincipal(context.Background(), auth.Principal{Kind: auth.PrincipalKindHuman, PrincipalID: uuid.NewString()})
	for _, ctx := range []context.Context{context.Background(), other} {
		if c, err := svc.GetQueryCapabilities(ctx, &clientv1.GetQueryCapabilitiesRequest{TransactionId: ro}); err == nil || c != nil {
			t.Fatalf("unauthorized capability = %v, %v", c, err)
		}
		if result, err := svc.ExecuteBoundedQuery(ctx, &clientv1.ExecuteBoundedQueryRequest{TransactionId: ro, Query: boundedQuery(anchor)}); err == nil || result != nil {
			t.Fatalf("unauthorized execute = %v, %v", result, err)
		}
	}

	direct := initDomainPolicyClientAPITest(t, domainPolicyFixtureOptions{SearchMode: graph.DomainSearchModeDisabled})
	directRead := direct.beginTransaction(t, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
	if caps, err := boundedQueryTestService(direct).GetQueryCapabilities(direct.ctx, &clientv1.GetQueryCapabilitiesRequest{TransactionId: directRead}); err != nil || caps.GetBoundedPredicateNegation() != nil {
		t.Fatalf("disabled search capability = %v, %v", caps, err)
	}
}
