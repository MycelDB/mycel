package server

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/readiness"
	"github.com/myceldb/mycel/internal/daemon/config"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type readinessTestTransport struct {
	partition consensus.GroupID
	blocked   atomic.Bool
	isolated  atomic.Uint64
	transport consensus.RoutedTransport
}

func (t *readinessTestTransport) Send(ctx context.Context, gid consensus.GroupID, from consensus.NodeID, messages []raftpb.Message) {
	if gid != t.partition {
		t.transport.Send(ctx, gid, from, messages)
		return
	}
	isolated := t.isolated.Load()
	if t.blocked.Load() || uint64(from) == isolated {
		return
	}
	for i := range messages {
		if messages[i].To != isolated {
			t.transport.Send(ctx, gid, from, messages[i:i+1])
		}
	}
}

func TestApplicationReadinessRequiresRaftQuorumAndRecovers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	voters := []consensus.NodeID{1, 2, 3}
	partition := consensus.PartitionGroupID(0)
	meta := consensus.SystemMetadata{ClusterID: "cluster_readiness_test", NodeCount: 3, PartitionCount: 1, ReplicaFactor: 3, Nodes: make(map[string]consensus.SystemNode)}
	routers := make(map[consensus.NodeID]*consensus.LocalMessageRouter)
	for _, id := range voters {
		name := fmt.Sprintf("node_%d", id)
		meta.Nodes[name] = consensus.SystemNode{NodeID: name, NodeName: name, RaftNodeID: uint64(id)}
		routers[id] = consensus.NewLocalMessageRouter()
	}
	tx := &readinessTestTransport{partition: partition, transport: consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(id consensus.NodeID) (consensus.MessageSender, bool) {
		r, ok := routers[id]
		return r, ok
	})}}
	tx.blocked.Store(true)
	groups := make(map[consensus.NodeID]*consensus.MultiGroup)
	for _, id := range voters {
		sm := func() consensus.StateMachine { return &consensus.MemoryStateMachine{} }
		g, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID: id, PeerNodeIDs: voters, PartitionCount: 1, Transport: tx, ElectionTick: 30, HeartbeatTick: 1,
			StateMachines: consensus.StateMachineFactoryFunc{System: sm, Partition: func(uint32) consensus.StateMachine { return sm() }},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(g.Stop)
		groups[id] = g
		for _, group := range g.Groups() {
			routers[id].Register(group)
		}
	}
	ticks, stopTick := context.WithCancel(ctx)
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		tick := time.NewTicker(10 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-ticks.Done():
				return
			case <-tick.C:
				for _, multi := range groups {
					system, _ := multi.Group(consensus.SystemGroupID)
					system.Tick()
					if !tx.blocked.Load() {
						graph, _ := multi.Group(partition)
						graph.Tick()
					}
				}
			}
		}
	}()
	defer func() { stopTick(); <-tickDone }()

	const token = "readiness-test-backend-token"
	servers := make(map[consensus.NodeID]*Server)
	addrs := make([]string, len(voters))
	ingress := quiesce.NewGate("readiness-test-ingress")
	// Start the two remote proof responders before the node whose health is
	// being checked. Its actual forwarding addresses are then known.
	for _, id := range []consensus.NodeID{2, 3, 1} {
		cfg := testServerConfig(t, ctx)
		name := fmt.Sprintf("node_%d", id)
		mgr, err := clustering.NewManager(ctx, clustering.Options{DataDir: t.TempDir(), NodeName: name, RaftMode: true, RaftLocalNodeID: uint64(id), RaftNodeCount: 3}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := mgr.ApplySystemMetadata(ctx, meta, id); err != nil {
			t.Fatal(err)
		}
		if err := mgr.MarkPartitionGroupsStarted(1, 1); err != nil {
			t.Fatal(err)
		}
		cfg.ClusteringManager, cfg.ClusteringServer, cfg.RaftGroups = mgr, mgr.BackendService(), groups[id]
		cfg.BackendClient, cfg.ClusterConfig = backend.Client{AuthToken: token}, config.ClusterConfig{RaftLocalNodeID: int(id), RaftNodeCount: 3, RaftPartitionCount: 1, RaftNodeAddrs: addrs}
		if id == 1 {
			cfg.HealthAddr, cfg.IngressGate = "127.0.0.1:0", ingress
		}
		srv, done, err := Start(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { srv.Stop(); <-done })
		servers[id], addrs[id-1] = srv, srv.Addr()
	}
	client := &http.Client{Timeout: 500 * time.Millisecond, Transport: &http.Transport{}}
	defer client.CloseIdleConnections()
	base := "http://" + servers[1].healthListener.Addr().String()
	get := func(path string) (int, string) {
		resp, err := client.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		defer resp.Body.Close()
		var body struct {
			Reason string `json:"reason"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode, body.Reason
	}
	getMetrics := func() string {
		resp, err := client.Get(base + "/metrics")
		if err != nil {
			t.Fatalf("GET /metrics: %v", err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("metrics response: status=%d headers=%v", resp.StatusCode, resp.Header)
		}
		return string(body)
	}
	if code, reason := get("/health/ready"); code != 503 || reason != readiness.ReasonNoLeader {
		t.Fatalf("before graph election: %d %s", code, reason)
	}
	if body := getMetrics(); !strings.Contains(body, "mycel_daemon_readiness 0") {
		t.Fatalf("not-ready metrics = %s", body)
	}
	if code, _ := get("/health/live"); code != 200 {
		t.Fatalf("live during election: %d", code)
	}
	conn, err := grpc.NewClient(servers[1].Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	clusterClient := adminv1.NewAdminClusterServiceClient(conn)
	if _, err := clusterClient.GetClusterHealth(ctx, &adminv1.GetClusterHealthRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated health: %v", err)
	}
	if _, err := clusterpb.NewClusterBackendServiceClient(conn).VerifyRaftReadiness(ctx, &clusterpb.VerifyRaftReadinessRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauthenticated proof: %v", err)
	}
	login, err := commonv1.NewAuthServiceClient(conn).Login(ctx, &commonv1.LoginRequest{Username: "admin", Password: "pass"})
	if err != nil {
		t.Fatal(err)
	}
	if body := getMetrics(); !strings.Contains(body, "mycel_requests_total{subsystem=\"daemon\",operation=\"execute\",outcome=\"succeeded\"} 1") {
		t.Fatalf("request metrics = %s", body)
	}
	authCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+login.GetAccessToken())
	assertPartition := func(wantReason string, wantLeader uint64) {
		t.Helper()
		h, err := clusterClient.GetClusterHealth(authCtx, &adminv1.GetClusterHealthRequest{})
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range h.GetApplicationReadiness().GetBlockingGroups() {
			if row.PartitionId != nil && row.GetPartitionId() == 0 && row.GetReason() == wantReason && row.GetKnownLeaderNodeId() == wantLeader && len(row.GetPlacedReplicaNodeIds()) == 3 {
				return
			}
		}
		t.Fatalf("missing partition blocker (%s, leader %d): %v", wantReason, wantLeader, h.GetApplicationReadiness())
	}
	assertPartition(readiness.ReasonNoLeader, 0)

	// Elect a remote leader before the other nodes reach their election tick.
	tx.blocked.Store(false)
	g, _ := groups[2].Group(partition)
	if err := g.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	waitHTTP := func(code int, reason string) {
		t.Helper()
		if err := consensus.WaitUntil(ctx, 25*time.Millisecond, func() bool {
			gotCode, gotReason := get("/health/ready")
			return code == gotCode && reason == gotReason
		}); err != nil {
			t.Fatalf("probe did not reach %d %q: %v", code, reason, err)
		}
	}
	waitHTTP(200, "")
	if body := getMetrics(); !strings.Contains(body, "mycel_daemon_readiness 1") {
		t.Fatalf("ready metrics = %s", body)
	}
	localView, _ := groups[1].Group(partition)
	if localView.Leader() != 2 {
		t.Fatalf("test should exercise a forwarded quorum proof, leader=%d", localView.Leader())
	}

	// A proof can be refreshed with one voter unavailable, but it must
	// still be bound to the actual three-voter Raft configuration.
	tx.isolated.Store(3)
	peerConn, err := grpc.NewClient(servers[2].Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer peerConn.Close()
	proofClient := clusterpb.NewClusterBackendServiceClient(peerConn)
	peerCtx := metadata.AppendToOutgoingContext(ctx, clusterBackendTokenHeader, token)
	proof := &clusterpb.VerifyRaftReadinessRequest{
		ProtocolVersion: clusterpb.ClusterProtocolVersion_CLUSTER_PROTOCOL_VERSION_V1,
		ClusterId:       meta.ClusterID, GroupId: string(partition), LeaderNodeId: 2, Term: g.ReadinessState().Term, VoterNodeIds: []uint64{1, 2},
	}
	if _, err := proofClient.VerifyRaftReadiness(peerCtx, proof); status.Code(err) != codes.Unavailable {
		t.Fatalf("proof accepted wrong voter set: %v", err)
	}
	proof.VoterNodeIds = []uint64{1, 2, 3}
	if _, err := proofClient.VerifyRaftReadiness(peerCtx, proof); err != nil {
		t.Fatalf("proof with two of three reachable voters: %v", err)
	}

	// Losing quorum but retaining the known leader must revoke readiness.
	tx.blocked.Store(true)
	waitHTTP(503, readiness.ReasonProbeFailed)
	assertPartition(readiness.ReasonProbeFailed, 2)
	if code, _ := get("/health/live"); code != 200 {
		t.Fatalf("live without quorum: %d", code)
	}
	tx.blocked.Store(false)
	waitHTTP(200, "")

	lease, err := ingress.Quiesce(ctx, quiesce.Request{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lease.Release(ctx) }()
	if code, reason := get("/health/ready"); code != 503 || reason != readiness.ReasonQuiesced {
		t.Fatalf("quiesced probe = %d %q", code, reason)
	}
}
