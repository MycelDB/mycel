package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type commitAwaitingRaft struct {
	graphservice.Manager
	entered   chan struct{}
	delivered <-chan struct{}
}

func (g *commitAwaitingRaft) CommitTransactionGraph(ctx context.Context, _ sessionmodel.GraphTransaction) (graphchange.CommitResult, error) {
	close(g.entered)
	select {
	case <-g.delivered:
		return graphchange.CommitResult{CommittedRevision: 1, OperationCount: 1}, nil
	case <-ctx.Done():
		return graphchange.CommitResult{}, ctx.Err()
	}
}

func (*commitAwaitingRaft) AcknowledgeTransactionFinalization(context.Context, sessionmodel.GraphTransaction) error {
	return nil
}

type shutdownRaftBackend struct {
	clusterpb.UnimplementedClusterBackendServiceServer
	delivered chan<- struct{}
}

func (b shutdownRaftBackend) DeliverRaftMessages(context.Context, *clusterpb.DeliverRaftMessagesRequest) (*clusterpb.DeliverRaftMessagesResponse, error) {
	close(b.delivered)
	return &clusterpb.DeliverRaftMessagesResponse{}, nil
}

// Exercise the real server's shutdown and both gRPC methods on its shared
// listener. Model only the commit's dependency on a new inbound Raft RPC so
// shutdown can overlap it deterministically, without changing election timing.
func TestGracefulShutdownKeepsRaftRPCsAvailableForAdmittedCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverCtx, shutdown := context.WithCancel(ctx)
	defer shutdown()
	cfg := testServerConfig(t, ctx)
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
		NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 1,
		Transport: consensus.RoutedTransport{}, DeferPartitionGroups: true,
		StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return &consensus.MemoryStateMachine{} }},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer groups.Stop()
	cfg.RaftGroups = groups
	system, _ := groups.Group(consensus.SystemGroupID)
	if err := system.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if err := consensus.WaitUntil(ctx, time.Millisecond, func() bool { system.Tick(); return system.Leader() == 1 }); err != nil {
		t.Fatal(err)
	}
	entered, delivered := make(chan struct{}), make(chan struct{})
	cfg.GraphManager = &commitAwaitingRaft{Manager: cfg.GraphManager, entered: entered, delivered: delivered}
	cfg.ClusteringServer = shutdownRaftBackend{delivered: delivered}
	cfg.ClusterBackendAuthToken = "fixture-cluster-token"
	srv, stopped, err := Start(serverCtx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Stop()
	conn, err := grpc.NewClient(srv.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	login, err := commonv1.NewAuthServiceClient(conn).Login(ctx, &commonv1.LoginRequest{Username: "alice", Password: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	principal := login.GetPrincipal().GetPrincipalId()
	session, err := cfg.SessionManager.OpenSession(ctx, sessionmodel.OpenSessionInput{PrincipalID: principal, SpaceID: uuid.NewString(), DomainID: uuid.NewString()})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := cfg.SessionManager.BeginTransaction(ctx, sessionmodel.BeginTransactionInput{PrincipalID: principal, SessionID: session.ID, Mode: sessionmodel.TransactionModeReadWrite})
	if err != nil {
		t.Fatal(err)
	}
	authCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+login.GetAccessToken())
	client := clientv1.NewTransactionServiceClient(conn)
	type commitResult struct {
		res *clientv1.CommitTransactionResponse
		err error
	}
	committed := make(chan commitResult, 1)
	go func() {
		res, err := client.CommitTransaction(authCtx, &clientv1.CommitTransactionRequest{TransactionId: tx.ID})
		committed <- commitResult{res: res, err: err}
	}()
	select {
	case <-entered:
	case out := <-committed:
		t.Fatalf("commit did not reach graph: %v", out.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	shutdown()

	// Synchronize with shutdown via a new commit. Before admission closes,
	// this nonexistent transaction safely returns NotFound without a write.
	late := &clientv1.CommitTransactionRequest{TransactionId: uuid.NewString()}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := client.CommitTransaction(authCtx, late)
		if status.Code(err) != codes.NotFound {
			if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "daemon is shutting down and is not admitting new commits" {
				t.Fatalf("expected commit admission to close before transport: %v", err)
			}
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("commit admission stayed open during shutdown")
		}
	}
	// Quorum reads must stay available to the commit as well as peer RPCs.
	if _, err := system.LinearizableRead(ctx); err != nil {
		t.Fatalf("quorum read interrupted during commit drain: %v", err)
	}
	peerCtx := metadata.AppendToOutgoingContext(ctx, clusterBackendTokenHeader, cfg.ClusterBackendAuthToken)
	if _, err := clusterpb.NewClusterBackendServiceClient(conn).DeliverRaftMessages(peerCtx, &clusterpb.DeliverRaftMessagesRequest{}); err != nil {
		t.Fatalf("Raft RPC interrupted during commit drain: %v", err)
	}
	select {
	case out := <-committed:
		commit := out.res.GetCommit()
		if out.err != nil || commit.GetCommittedRevision() != 1 || commit.GetOperationCount() != 1 {
			t.Fatalf("admitted commit did not receive its receipt: %v", out.err)
		}
	case <-ctx.Done():
		t.Fatal("admitted commit did not finish")
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("server exit: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("server did not stop")
	}
	if _, err := system.LinearizableRead(ctx); !errors.Is(err, consensus.ErrReadBarrierShutdown) {
		t.Fatalf("gRPC server stopped without closing quorum reads: %v", err)
	}
}
