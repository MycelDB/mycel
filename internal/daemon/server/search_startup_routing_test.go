package server

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/daemon/config"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	daegraph "github.com/myceldb/mycel/internal/graph/service"
	lexicalindex "github.com/myceldb/mycel/internal/search/lexical/index"
	lexicalservice "github.com/myceldb/mycel/internal/search/lexical/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestStatelessSearchForwardsAfterStartupMetadataOnExistingServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const backendToken = "startup-forwarding-test"
	const nodeID = "00000000-0000-0000-0000-000000000005"
	meta := consensus.SystemMetadata{
		ClusterID: "cluster_test", ClusterName: "dev", NodeCount: 3, PartitionCount: 1, ReplicaFactor: 3,
		Nodes: map[string]consensus.SystemNode{
			"node_1": {NodeID: "node_1", RaftNodeID: 1, NodeName: "follower"},
			"node_2": {NodeID: "node_2", RaftNodeID: 2, NodeName: "leader"},
			"node_3": {NodeID: "node_3", RaftNodeID: 3, NodeName: "peer"},
		},
	}
	newConfig := func(local consensus.NodeID, name string, lexical lexicalservice.Manager) (Config, *clustering.Manager) {
		cfg := testServerConfig(t, ctx)
		mgr, err := clustering.NewManager(ctx, clustering.Options{DataDir: t.TempDir(), NodeName: name, ClusterName: meta.ClusterName, RaftMode: true, RaftLocalNodeID: uint64(local), RaftNodeCount: meta.NodeCount}, nil)
		if err != nil {
			t.Fatal(err)
		}
		cfg.ClusteringManager, cfg.ClusteringServer = mgr, mgr.BackendService()
		cfg.BackendClient = backend.Client{AuthToken: backendToken}
		cfg.ClusterConfig = config.ClusterConfig{RaftLocalNodeID: int(local), RaftNodeCount: 3, RaftPartitionCount: 1, RaftReplicaFactor: 3, RaftNodeAddrs: []string{"127.0.0.1:1", "127.0.0.1:1", "127.0.0.1:1"}}
		cfg.GraphManager = startupSearchGraph{Manager: cfg.GraphManager, local: local}
		cfg.LexicalManager = lexical
		return cfg, mgr
	}
	start := func(cfg Config) *Server {
		t.Helper()
		srv, done, err := Start(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			srv.Stop()
			if err := <-done; err != nil {
				t.Errorf("server shutdown: %v", err)
			}
		})
		return srv
	}
	leaderLexical := &startupSearchLexical{nodeID: nodeID}
	leaderCfg, leader := newConfig(2, "leader", leaderLexical)
	if err := leader.ApplySystemMetadata(ctx, meta, 2); err != nil {
		t.Fatal(err)
	}
	if err := leader.MarkPartitionGroupsStarted(1, 1); err != nil {
		t.Fatal(err)
	}
	remote := start(leaderCfg)

	followerLexical := &startupSearchLexical{} // fenced owner: nothing may be read locally
	followerCfg, follower := newConfig(1, "follower", followerLexical)
	if follower.Identity().ClusterID != "" {
		t.Fatal("expected an initially empty cluster identity")
	}
	followerCfg.ClusterConfig.RaftNodeAddrs[1] = remote.Addr()
	pool := backend.NewForwardingConnPool(backend.Client{AuthToken: backendToken}, followerCfg.ClusterConfig.RaftNodeAddrs)
	t.Cleanup(func() { _ = pool.Close() })
	followerCfg.ForwardingConnPool = pool
	ingress := start(followerCfg)
	conn, err := grpc.NewClient(ingress.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	login, err := commonv1.NewAuthServiceClient(conn).Login(ctx, &commonv1.LoginRequest{Username: "alice", Password: "test"})
	if err != nil {
		t.Fatal(err)
	}
	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+login.GetAccessToken())
	spaceID := "00000000-0000-0000-0000-000000000003"
	domainID := "00000000-0000-0000-0000-000000000004"
	client := clientv1.NewSearchServiceClient(conn)
	search := &clientv1.SearchRequest{SpaceId: spaceID, DomainId: domainID, Mode: clientv1.SearchMode_SEARCH_MODE_LEXICAL, Lexical: &clientv1.LexicalSearchOptions{Query: proto.String("test")}, AllowStale: true}
	indexStatus := &clientv1.GetLexicalIndexStatusRequest{SpaceId: spaceID, DomainId: domainID}
	checkPending := func(stage string) {
		t.Helper()
		if _, err := client.Search(callCtx, search); status.Code(err) != codes.Unavailable {
			t.Errorf("%s: remote search should report unavailable routing, got %v", stage, err)
		}
		if _, err := client.GetLexicalIndexStatus(callCtx, indexStatus); status.Code(err) != codes.Unavailable {
			t.Errorf("%s: remote status should report unavailable routing, got %v", stage, err)
		}
		if leaderLexical.statusCalls.Load() != 0 {
			t.Errorf("%s: search reached the leader before ingress was ready", stage)
		}
	}
	checkPending("before metadata")
	if err := follower.ApplySystemMetadata(ctx, meta, 1); err != nil {
		t.Fatal(err)
	}
	checkPending("before partition readiness")
	if err := follower.MarkPartitionGroupsStarted(1, 1); err != nil {
		t.Fatal(err)
	}
	res, err := client.Search(callCtx, search)
	if err != nil || len(res.GetResults()) != 1 || res.GetResults()[0].GetNodeId() != nodeID {
		t.Errorf("ready follower did not serve the leader's search result: %v", err)
	}
	index, err := client.GetLexicalIndexStatus(callCtx, indexStatus)
	if err != nil || index.GetStatus().GetIndexedGraphRevision() != 10 {
		t.Errorf("ready follower did not serve the leader's index status: %v", err)
	}
	if followerLexical.statusCalls.Load() != 0 || followerLexical.searchCalls.Load() != 0 || leaderLexical.searchCalls.Load() != 1 {
		t.Fatal("search must only access the leader's lexical projection after readiness")
	}
}

type startupSearchGraph struct {
	daegraph.Manager
	local consensus.NodeID
}

func (g startupSearchGraph) GraphWriteRoute(context.Context, string) (consensus.NodeID, consensus.NodeID, error) {
	return 2, g.local, nil
}

func (startupSearchGraph) CurrentRevision(context.Context, string) (int64, error) { return 10, nil }

type startupSearchLexical struct {
	lexicalservice.Manager
	nodeID      string
	statusCalls atomic.Int32
	searchCalls atomic.Int32
}

func (l *startupSearchLexical) Status(_ context.Context, spaceID, domainID string, latest uint64) lexicalservice.Status {
	l.statusCalls.Add(1)
	if l.nodeID == "" {
		return lexicalservice.Status{State: lexicalservice.StateUnavailable}
	}
	return lexicalservice.Status{SpaceID: spaceID, DomainID: domainID, State: lexicalservice.StateFresh, IndexedGraphRevision: latest, LatestKnownGraphRevision: latest}
}

func (l *startupSearchLexical) Search(context.Context, string, string, string, lexicalindex.SearchOptions) (lexicalindex.SearchResponse, error) {
	l.searchCalls.Add(1)
	return lexicalindex.SearchResponse{Results: []lexicalindex.Result{{NodeID: l.nodeID, IndexedGraphRevision: 10}}}, nil
}
