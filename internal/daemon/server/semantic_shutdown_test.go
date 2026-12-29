package server

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	clustermodel "github.com/myceldb/mycel/internal/clustering/model"
	daemonconfig "github.com/myceldb/mycel/internal/daemon/config"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	daemonsemantic "github.com/myceldb/mycel/internal/semantic/service"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type pausedSemanticApply struct {
	daemonsemantic.RaftStateMachine
	entered chan<- uint64
	resume  <-chan struct{}
}

func (s pausedSemanticApply) ApplyCommand(ctx context.Context, apply consensus.ApplyContext, cmd consensus.RaftCommand) error {
	select {
	case s.entered <- apply.RaftIndex:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case <-s.resume:
		return s.RaftStateMachine.ApplyCommand(ctx, apply, cmd)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Keep a real peer RPC blocked in a semantic Raft proposal while the server
// shuts down. Cancel the RPC's wait, not the submitted claim or Raft apply.
func TestGracefulShutdownReleasesSemanticDirtyWorkProposalWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	serverCtx, shutdown := context.WithCancel(ctx)
	defer shutdown()
	cfg := testServerConfig(t, ctx)
	semantic := daemonsemantic.NewModule(daemonsemantic.Config{GraphReader: cfg.GraphManager})
	rt := &daemonruntime.Runtime{Config: daemonconfig.Config{DataDir: t.TempDir()}, Logger: slog.Default()}
	if result := semantic.Init(ctx, rt); !result.OK {
		t.Fatal(result.Error)
	}
	cfg.SemanticManager = semantic
	spaceID := domainspace.SpaceID(uuid.New())
	maintenance, err := semantic.MaintenanceManager(ctx, spaceID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := maintenance.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{
		SpaceID: spaceID, SemanticRuleID: domainsemantic.SemanticRuleID(uuid.New()),
		EmbeddingBindingKey: "shutdown-test", TargetNodeID: graphmodel.NodeID(uuid.New()),
	}); err != nil {
		t.Fatalf("seed ready semantic dirty work: %v", err)
	}
	entered := make(chan uint64, 1)
	resume := make(chan struct{})
	groups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
		NodeID: 1, PeerNodeIDs: []consensus.NodeID{1}, PartitionCount: 1, Transport: consensus.RoutedTransport{},
		StateMachines: consensus.StateMachineFactoryFunc{
			System: func() consensus.StateMachine { return &consensus.MemoryStateMachine{} },
			Partition: func(uint32) consensus.StateMachine {
				return pausedSemanticApply{daemonsemantic.RaftStateMachine{Module: semantic, PartitionCount: 1}, entered, resume}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer groups.Stop()
	cfg.RaftGroups = groups
	const token = "fixture-cluster-token"
	semantic.EnableExperimentalRaft(groups, 1)
	semantic.EnableExperimentalRaftNetworking(1, nil, backend.Client{AuthToken: token})
	peer := backend.NewService(clustermodel.NodeIdentity{}, clustermodel.NodeStateClustered, nil)
	peer.SemanticReader = semantic
	cfg.ClusteringServer = peer
	cfg.BackendClient = backend.Client{AuthToken: token}

	group, _ := groups.Group(consensus.PartitionGroupID(0))
	if err := group.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if err := consensus.WaitUntil(ctx, time.Millisecond, func() bool { group.Tick(); return group.Leader() == 1 }); err != nil {
		t.Fatal(err)
	}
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

	caller, cancelCaller := context.WithCancel(context.Background())
	defer cancelCaller()
	peerCtx := metadata.AppendToOutgoingContext(caller, clusterBackendTokenHeader, token)
	result := make(chan error, 1)
	go func() {
		_, err := clusterpb.NewClusterBackendServiceClient(conn).ExecuteRaftSemanticRead(peerCtx, &clusterpb.ExecuteRaftSemanticReadRequest{
			ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
			SpaceId:         spaceID.String(),
			Payload:         []byte(fmt.Sprintf(`{"op":"process_dirty_work","process":{"SpaceID":%q,"Limit":1}}`, spaceID.String())),
		})
		result <- err
	}()
	var index uint64
	select {
	case index = <-entered:
	case err := <-result:
		t.Fatalf("worker never submitted its claim: %v", err)
	case <-ctx.Done():
		t.Fatal("semantic claim did not reach Raft apply")
	}
	shutdown()
	select {
	case err := <-result:
		if status.Code(err) != codes.Unavailable || !strings.Contains(status.Convert(err).Message(), "semantic raft proposal for partition 0 failed: context canceled") {
			t.Fatalf("shutdown did not return the canceled semantic proposal wait: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("shutdown did not release the in-flight semantic proposal wait")
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("gRPC server did not exit")
	}
	if caller.Err() != nil {
		t.Fatal("remote caller did not stay live throughout shutdown")
	}
	_, err = semantic.ProcessDirtyWork(ctx, daemonsemantic.ProcessInput{SpaceID: spaceID, Limit: 1})
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "daemon is shutting down and is not admitting semantic dirty work" {
		t.Fatalf("new semantic dirty work after shutdown was not rejected at admission: %v", err)
	}
	close(resume)
	if err := group.WaitApplied(ctx, index); err != nil {
		t.Fatalf("submitted claim did not finish applying after cancellation: %v", err)
	}
}
