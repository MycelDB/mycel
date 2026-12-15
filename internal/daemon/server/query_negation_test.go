package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/daemon/config"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	identity "github.com/myceldb/mycel/internal/identity/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	daemonsession "github.com/myceldb/mycel/internal/session/service"
	daemonspace "github.com/myceldb/mycel/internal/space/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestStandaloneBoundedNegationThroughDaemon(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cfg := testServerConfig(t, ctx)
	graphs := cfg.GraphManager.(*daegraph.Module)
	t.Cleanup(func() {
		if err := graphs.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	})
	principals := principalservice.NewModule()
	spaces := daemonspace.NewModule().WithPrincipalAuthorizer(principals)
	sessions := daemonsession.NewModule()
	rt := &daemonruntime.Runtime{Config: config.Config{DataDir: t.TempDir()}, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := rt.InitServices(ctx, []daemonruntime.Service{principals, spaces, sessions}); err != nil {
		t.Fatal(err)
	}
	graphs.SetTransactionValidator(sessions)
	cfg.PrincipalManager, cfg.SpaceManager, cfg.SessionManager = principals, spaces, sessions

	const password = "standalone-query-fixture-password"
	createPrincipal := func(username string) string {
		t.Helper()
		p, err := principals.CreatePrincipal(ctx, principalservice.CreatePrincipalInput{
			Username: username, Password: password, Kind: principalservice.PrincipalKindHuman, LoginEnabled: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return p.ID
	}
	owner := createPrincipal("owner")
	reader := createPrincipal("reader")
	space, domain, err := spaces.CreateSpace(ctx, daemonspace.CreateSpaceInput{Name: "Standalone bounded reads", OwnerPrincipalID: identity.PrincipalID(owner)})
	if err != nil {
		t.Fatal(err)
	}
	spaceID, domainID := space.SpaceID.String(), domain.ID.String()
	grant := func(capability string) string {
		t.Helper()
		g, _, err := principals.GrantCapability(ctx, reader, capability, principalservice.AccessScope{Type: "space", SpaceID: spaceID}, "bounded query test", owner)
		if err != nil {
			t.Fatal(err)
		}
		return g.ID
	}
	for _, capability := range []string{"space.read", "domain.read", "graph.read"} {
		grant(capability)
	}

	certDir := t.TempDir()
	ca, key, caPath := writeTestCA(t, certDir)
	certPath, keyPath := writeTestCert(t, certDir, "bounded-query", ca, key, true, net.ParseIP("127.0.0.1"))
	cfg.TLSConfig, err = LoadTLSConfig(certPath, keyPath, "", false)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- srv.Serve() }()
	t.Cleanup(func() {
		srv.Stop()
		if err := <-serving; err != nil {
			t.Error(err)
		}
	})
	roots := x509.NewCertPool()
	pem, err := os.ReadFile(caPath)
	if err != nil || !roots.AppendCertsFromPEM(pem) {
		t.Fatalf("fixture TLS CA: %v", err)
	}
	conn, err := grpc.NewClient("passthrough:///"+srv.Addr(), grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	authAPI := commonv1.NewAuthServiceClient(conn)
	login := func(username string) context.Context {
		t.Helper()
		out, err := authAPI.Login(ctx, &commonv1.LoginRequest{Username: username, Password: password})
		if err != nil || out.GetAccessToken() == "" {
			t.Fatalf("fixture login: %v", err)
		}
		return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+out.GetAccessToken())
	}
	txs := clientv1.NewTransactionServiceClient(conn)
	begin := func(caller context.Context, mode clientv1.TransactionMode) string {
		t.Helper()
		opened, err := clientv1.NewSessionServiceClient(conn).OpenSession(caller, &clientv1.OpenSessionRequest{SpaceId: spaceID, DomainId: domainID})
		if err != nil {
			t.Fatalf("open session: %v", err)
		}
		out, err := txs.BeginTransaction(caller, &clientv1.BeginTransactionRequest{SessionId: opened.GetSession().GetSessionId(), Mode: mode})
		if err != nil {
			t.Fatalf("begin transaction: %v", err)
		}
		return out.GetTransaction().GetTransactionId()
	}
	writer := login("owner")
	write := begin(writer, clientv1.TransactionMode_TRANSACTION_MODE_READ_WRITE)
	graphAPI := clientv1.NewGraphServiceClient(conn)
	ids := make([]string, 0, 2)
	for range 2 {
		created, err := graphAPI.CreateNode(writer, &clientv1.CreateNodeRequest{TransactionId: write, Node: &clientv1.NodeCreate{Labels: []string{"Document"}}})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, created.GetNode().GetNodeId())
	}
	if _, err := txs.CommitTransaction(writer, &clientv1.CommitTransactionRequest{TransactionId: write}); err != nil {
		t.Fatal(err)
	}

	caller := login("reader")
	read := begin(caller, clientv1.TransactionMode_TRANSACTION_MODE_READ_ONLY)
	query := clientv1.NewQueryServiceClient(conn)
	caps := &clientv1.GetQueryCapabilitiesRequest{TransactionId: read}
	request := &clientv1.ExecuteGQLRequest{
		TransactionId: read, PageSize: 1,
		Query: "MATCH (n:Document) WHERE (n.node_id = $first OR n.node_id = $second) AND NOT n.status = 'archived' RETURN n",
		Params: map[string]*clientv1.QueryParameterValue{
			"first":  {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue(ids[0])}},
			"second": {Value: &clientv1.QueryParameterValue_ScalarOrStructured{ScalarOrStructured: structpb.NewStringValue(ids[1])}},
		},
	}
	if out, err := query.GetQueryCapabilities(ctx, caps); status.Code(err) != codes.Unauthenticated || out != nil {
		t.Fatalf("unauthenticated discovery error=%v", err)
	}
	if out, err := query.GetQueryCapabilities(caller, caps); status.Code(err) != codes.PermissionDenied || out != nil {
		t.Fatalf("discovery without query.run error=%v", err)
	}
	if out, err := query.ExecuteGQL(caller, request); status.Code(err) != codes.PermissionDenied || out != nil {
		t.Fatalf("execution without query.run error=%v", err)
	}
	grantID := grant("query.run")
	if out, err := query.GetQueryCapabilities(caller, caps); err != nil || out.GetBoundedPredicateNegation().GetMaxNodeIds() != 256 {
		t.Fatalf("standalone discovery error=%v", err)
	}
	if out, err := query.ExplainGQL(caller, &clientv1.ExplainGQLRequest{TransactionId: read, Query: request.Query, Params: request.Params}); err != nil || out.GetDiagnostics().GetFullScan() || out.GetDiagnostics().GetNodeReadCalls() != 0 || out.GetDiagnostics().GetPlan() != "BoundedNodeIDComplement" {
		t.Fatalf("bounded explain error=%v, diagnostics=%v", err, out.GetDiagnostics())
	}
	first, err := query.ExecuteGQL(caller, request)
	if err != nil || len(first.GetResult().GetRows()) != 1 || first.GetResult().GetNextPageToken() == "" || first.GetDiagnostics().GetFullScan() {
		t.Fatalf("first bounded page error=%v", err)
	}
	request.PageToken = first.GetResult().GetNextPageToken()
	if out, err := query.ExecuteGQL(login("reader"), request); status.Code(err) != codes.PermissionDenied || out != nil {
		t.Fatalf("continuation from another login error=%v", err)
	}
	second, err := query.ExecuteGQL(caller, request)
	if err != nil || len(second.GetResult().GetRows()) != 1 || second.GetResult().GetNextPageToken() != "" {
		t.Fatalf("second bounded page error=%v", err)
	}
	for i, page := range []*clientv1.ExecuteGQLResponse{first, second} {
		want := min(ids[0], ids[1])
		if i == 1 {
			want = max(ids[0], ids[1])
		}
		if got := page.GetResult().GetRows()[0].GetFields()["n"].GetNode().GetNodeId(); got != want {
			t.Fatalf("bounded page %d returned the wrong node", i+1)
		}
	}

	if _, err := principals.RevokeCapability(ctx, reader, grantID, owner); err != nil {
		t.Fatal(err)
	}
	if out, err := query.ExecuteGQL(caller, request); status.Code(err) != codes.PermissionDenied || out != nil {
		t.Fatalf("execution after capability revocation error=%v", err)
	}
	grant("query.run")
	if out, err := query.ExecuteGQL(caller, request); status.Code(err) != codes.InvalidArgument || out != nil {
		t.Fatalf("stale continuation after restoring capability error=%v", err)
	}
	if _, err := authAPI.Logout(caller, &commonv1.LogoutRequest{}); err != nil {
		t.Fatal(err)
	}
	if out, err := query.ExecuteGQL(caller, request); status.Code(err) != codes.Unauthenticated || out != nil {
		t.Fatalf("execution after logout error=%v", err)
	}
}
