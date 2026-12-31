package admin

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogbackend "github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	consensustestutil "github.com/myceldb/mycel/internal/clustering/consensus/testutil"
	"github.com/myceldb/mycel/internal/clustering/model"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	"github.com/myceldb/mycel/internal/daemon/config"
	daemonruntime "github.com/myceldb/mycel/internal/daemon/runtime"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"github.com/myceldb/mycel/internal/schema/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type adminDefinitionRaftDomainResolver struct {
	spaceID  string
	domainID graphmodel.DomainID
}

func (r adminDefinitionRaftDomainResolver) GetDomain(_ context.Context, id string) (graphmodel.Domain, error) {
	if id != r.domainID.String() {
		return graphmodel.Domain{}, fmt.Errorf("domain is outside the Raft routing fixture")
	}
	return graphmodel.Domain{ID: r.domainID, SpaceID: uuid.MustParse(r.spaceID)}, nil
}

type adminDefinitionRaftGraphReader struct {
	module *graphservice.Module
	calls  atomic.Uint64
	mu     sync.RWMutex
	gate   <-chan struct{}
}

func (r *adminDefinitionRaftGraphReader) ExecuteLocalRaftGraphRead(ctx context.Context, spaceID string, payload []byte) ([]byte, error) {
	r.calls.Add(1)
	r.mu.RLock()
	gate := r.gate
	r.mu.RUnlock()
	if gate != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-gate:
		}
	}
	return r.module.ExecuteLocalRaftGraphRead(ctx, spaceID, payload)
}

func (r *adminDefinitionRaftGraphReader) setGate(gate <-chan struct{}) {
	r.mu.Lock()
	r.gate = gate
	r.mu.Unlock()
}

type adminDefinitionRaftNode struct {
	id          consensus.NodeID
	graph       *graphservice.Module
	catalog     *schemaservice.SchemaManager
	groups      *consensus.MultiGroup
	reader      *adminDefinitionRaftGraphReader
	forwarding  *catalogbackend.ForwardingConnPool
	backendStop func()
}

type adminDefinitionRaftCluster struct {
	ctx             context.Context
	cancel          context.CancelFunc
	spaceID         string
	domainID        graphmodel.DomainID
	partitionCount  uint32
	nodes           map[consensus.NodeID]*adminDefinitionRaftNode
	active          map[consensus.NodeID]bool
	stopTicks       chan struct{}
	tickLoopDone    chan struct{}
	tickLoopStarted bool
}

func newAdminDefinitionRaftCluster(t *testing.T, spaceID string, domainID graphmodel.DomainID) *adminDefinitionRaftCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	cluster := &adminDefinitionRaftCluster{
		ctx: ctx, cancel: cancel, spaceID: spaceID, domainID: domainID,
		partitionCount: 1, nodes: make(map[consensus.NodeID]*adminDefinitionRaftNode), active: make(map[consensus.NodeID]bool), stopTicks: make(chan struct{}), tickLoopDone: make(chan struct{}),
	}
	t.Cleanup(cluster.stop)
	peers := []consensus.NodeID{1, 2, 3}
	for _, id := range peers {
		rt := &daemonruntime.Runtime{
			Config: config.Config{DataDir: t.TempDir(), Cluster: config.ClusterConfig{RaftLocalNodeID: int(id), RaftNodeAddrs: []string{"node-a", "node-b", "node-c"}}},
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		}
		graph := graphservice.NewModule()
		if result := graph.Init(ctx, rt); !result.OK {
			cancel()
			t.Fatalf("initialize graph module on node %d: %v", id, result.Error)
		}
		cluster.nodes[id] = &adminDefinitionRaftNode{id: id, graph: graph, reader: &adminDefinitionRaftGraphReader{module: graph}}
		cluster.active[id] = true
	}
	groups, err := consensustestutil.StartInMemoryMultiGroupClusterWithFactory(ctx, consensus.MultiGroupOptions{
		PeerNodeIDs: peers, PartitionCount: cluster.partitionCount, ElectionTick: 100, HeartbeatTick: 1,
	}, func(id consensus.NodeID) consensus.StateMachineFactory {
		return consensus.StateMachineFactoryFunc{
			System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() },
			Partition: func(uint32) consensus.StateMachine {
				return graphservice.RaftStateMachine{Module: cluster.nodes[id].graph, PartitionCount: cluster.partitionCount}
			},
		}
	})
	if err != nil {
		cancel()
		t.Fatalf("start in-memory graph Raft cluster: %v", err)
	}
	for id, node := range cluster.nodes {
		node.groups = groups[id]
		node.graph.EnableExperimentalRaft(node.groups, cluster.partitionCount)
	}
	addrs := make([]string, len(peers))
	for _, id := range peers {
		node := cluster.nodes[id]
		addr, stop := startAdminDefinitionRaftBackend(t, id, node.reader)
		node.backendStop = stop
		addrs[int(id)-1] = addr
	}
	for _, node := range cluster.nodes {
		node.forwarding = catalogbackend.NewForwardingConnPool(catalogbackend.Client{}, addrs)
		node.graph.EnableExperimentalRaftNetworking(node.id, addrs, catalogbackend.Client{})
		node.graph.SetForwardingConnPool(node.forwarding)
		node.catalog = schemaservice.NewManager(storage.NewMemoryStore())
		node.catalog.SetDomainTransactionAuthority(node.graph)
		node.catalog.SetDomainSpaceResolver(adminDefinitionRaftDomainResolver{spaceID: spaceID, domainID: domainID})
	}
	cluster.tickLoopStarted = true
	go cluster.tickLoop()
	return cluster
}

func startAdminDefinitionRaftBackend(t *testing.T, id consensus.NodeID, reader *adminDefinitionRaftGraphReader) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen backend for node %d: %v", id, err)
	}
	service := catalogbackend.NewService(model.NodeIdentity{Version: model.NodeIdentityVersion, NodeID: fmt.Sprintf("node_%d", id), ClusterID: "definition-routing-test", ClusterAdmitted: true}, model.NodeStateClustered, nil)
	service.GraphReader = reader
	server := grpc.NewServer()
	clusterpb.RegisterClusterBackendServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			server.Stop()
			_ = listener.Close()
		})
	}
	return listener.Addr().String(), stop
}

func (c *adminDefinitionRaftCluster) tickLoop() {
	defer close(c.tickLoopDone)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-c.stopTicks:
			return
		case <-ticker.C:
			for _, node := range c.nodes {
				if node.groups != nil {
					node.groups.Tick()
				}
			}
		}
	}
}

func (c *adminDefinitionRaftCluster) stop() {
	close(c.stopTicks)
	if c.tickLoopStarted {
		<-c.tickLoopDone
	}
	for _, node := range c.nodes {
		if node.forwarding != nil {
			_ = node.forwarding.Close()
		}
		if node.backendStop != nil {
			node.backendStop()
		}
		if node.groups != nil {
			node.groups.Stop()
		}
	}
	c.cancel()
}

func (c *adminDefinitionRaftCluster) partitionLeader(t *testing.T) consensus.NodeID {
	t.Helper()
	var leader consensus.NodeID
	if err := consensus.WaitUntil(c.ctx, 10*time.Millisecond, func() bool {
		counts := map[consensus.NodeID]int{}
		for id, node := range c.nodes {
			if !c.active[id] {
				continue
			}
			group, ok := node.groups.Group(consensus.PartitionGroupID(0))
			if ok && group.Leader() != 0 && c.active[group.Leader()] {
				counts[group.Leader()]++
			}
		}
		for candidate, count := range counts {
			if count >= 2 {
				leader = candidate
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("partition leader not elected: %v", err)
	}
	return leader
}

func (c *adminDefinitionRaftCluster) setUpDefinition(t *testing.T) (schemaservice.DomainCatalogScope, string, string) {
	t.Helper()
	leader := c.nodes[c.partitionLeader(t)]
	scope := schemaservice.DomainCatalogScope{SpaceID: c.spaceID, DomainID: c.domainID}
	definitionID, versionID := uuid.NewString(), uuid.NewString()
	if _, err := leader.catalog.CreateEmbeddingDefinition(c.ctx, schemaservice.CreateEmbeddingDefinitionInput{
		Scope: scope, ID: definition.ID(definitionID), Key: "body", DisplayName: "Body", IdempotencyKey: "routing-definition",
	}); err != nil {
		t.Fatalf("create authoritative embedding definition: %v", err)
	}
	if _, err := leader.catalog.CreateEmbeddingDefinitionVersion(c.ctx, schemaservice.CreateEmbeddingDefinitionVersionInput{
		Scope: scope, DefinitionID: definition.ID(definitionID), ID: definition.VersionID(versionID),
		EmbeddingTypeID: "type-1", EmbeddingTypeFingerprint: "type-fingerprint", EmbeddingTypeUsageClaimID: "claim-1",
		GenerationMode: definition.GenerationExternal,
		FieldBindings:  []definition.FieldBinding{{OutputName: "body", Order: 0, Source: definition.SourceSelector{ValueKind: definition.SourceDynamicPath, DynamicPath: "body", Cardinality: definition.SourceSingle}}},
		IdempotencyKey: "routing-definition-version",
	}); err != nil {
		t.Fatalf("create authoritative embedding-definition version: %v", err)
	}
	return scope, definitionID, versionID
}

func (c *adminDefinitionRaftCluster) assertPublicReads(t *testing.T, scope schemaservice.DomainCatalogScope, definitionID, versionID string) {
	t.Helper()
	leader := c.partitionLeader(t)
	activeCount := 0
	for id, node := range c.nodes {
		if !c.active[id] {
			continue
		}
		activeCount++
		node := node
		t.Run(fmt.Sprintf("ingress_node_%d", node.id), func(t *testing.T) {
			service := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithDomainCatalog(node.catalog)
			principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1"}
			conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
				adminv1.RegisterAdminEmbeddingDefinitionServiceServer(server, service)
			}, false)
			api := adminv1.NewAdminEmbeddingDefinitionServiceClient(conn)
			rpcCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			protoScope := &commonv1.ResourceScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID.String()}
			got, err := api.GetEmbeddingDefinition(rpcCtx, &adminv1.GetEmbeddingDefinitionRequest{Scope: protoScope, EmbeddingDefinitionId: definitionID})
			if err != nil || got.GetEmbeddingDefinition().GetEmbeddingDefinitionId() != definitionID {
				t.Fatalf("GetEmbeddingDefinition response=%v err=%v", got, err)
			}
			listed, err := api.ListEmbeddingDefinitions(rpcCtx, &adminv1.ListEmbeddingDefinitionsRequest{Scope: protoScope})
			if err != nil || len(listed.GetEmbeddingDefinitions()) != 1 || listed.GetEmbeddingDefinitions()[0].GetEmbeddingDefinitionId() != definitionID {
				t.Fatalf("ListEmbeddingDefinitions response=%v err=%v", listed, err)
			}
			gotVersion, err := api.GetEmbeddingDefinitionVersion(rpcCtx, &adminv1.GetEmbeddingDefinitionVersionRequest{Scope: protoScope, EmbeddingDefinitionVersionId: versionID})
			if err != nil || gotVersion.GetEmbeddingDefinitionVersion().GetEmbeddingDefinitionVersionId() != versionID {
				t.Fatalf("GetEmbeddingDefinitionVersion response=%v err=%v", gotVersion, err)
			}
			listedVersions, err := api.ListEmbeddingDefinitionVersions(rpcCtx, &adminv1.ListEmbeddingDefinitionVersionsRequest{Scope: protoScope, EmbeddingDefinitionId: definitionID})
			if err != nil || len(listedVersions.GetEmbeddingDefinitionVersions()) != 1 || listedVersions.GetEmbeddingDefinitionVersions()[0].GetEmbeddingDefinitionVersionId() != versionID {
				t.Fatalf("ListEmbeddingDefinitionVersions response=%v err=%v", listedVersions, err)
			}
			if _, err := api.ListEmbeddingDefinitionUsage(rpcCtx, &adminv1.ListEmbeddingDefinitionUsageRequest{Scope: protoScope, EmbeddingDefinitionId: definitionID}); err != nil {
				t.Fatalf("ListEmbeddingDefinitionUsage error=%v", err)
			}
		})
	}
	expectedForwardedReads := uint64((activeCount - 1) * 10)
	for id, node := range c.nodes {
		if !c.active[id] {
			continue
		}
		calls := node.reader.calls.Load()
		if id == leader {
			if calls < expectedForwardedReads {
				t.Fatalf("partition leader backend received only %d forwarded reads, want at least %d", calls, expectedForwardedReads)
			}
		} else if calls != 0 {
			t.Fatalf("non-leader node %d unexpectedly received graph-read forwarding calls: %d", id, calls)
		}
	}
}

func TestPublicEmbeddingDefinitionReadsUseRealGraphRaftForwardingAcrossIngressAndLeadershipChange(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := graphmodel.DomainID(uuid.New())
	cluster := newAdminDefinitionRaftCluster(t, spaceID, domainID)
	scope, definitionID, versionID := cluster.setUpDefinition(t)
	oldLeader := cluster.partitionLeader(t)
	cluster.assertPublicReads(t, scope, definitionID, versionID)

	oldLeaderNode := cluster.nodes[oldLeader]
	cluster.active[oldLeader] = false
	oldLeaderNode.groups.Stop()
	oldLeaderNode.backendStop()
	oldLeaderNode.backendStop = nil
	newLeader := cluster.partitionLeader(t)
	if newLeader == oldLeader {
		t.Fatalf("partition leader did not change after campaign: old=%d new=%d", oldLeader, newLeader)
	}
	for _, node := range cluster.nodes {
		node.reader.calls.Store(0)
	}
	cluster.assertPublicReads(t, scope, definitionID, versionID)
}

func TestPublicEmbeddingDefinitionReadDoesNotServeWithoutRaftQuorum(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := graphmodel.DomainID(uuid.New())
	cluster := newAdminDefinitionRaftCluster(t, spaceID, domainID)
	scope, definitionID, _ := cluster.setUpDefinition(t)
	leader := cluster.partitionLeader(t)
	for id, node := range cluster.nodes {
		if id == leader {
			continue
		}
		node.groups.Stop()
		node.backendStop()
		node.backendStop = nil
	}
	leaderNode := cluster.nodes[leader]
	service := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithDomainCatalog(leaderNode.catalog)
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminEmbeddingDefinitionServiceServer(server, service)
	}, false)
	api := adminv1.NewAdminEmbeddingDefinitionServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	response, err := api.GetEmbeddingDefinition(ctx, &adminv1.GetEmbeddingDefinitionRequest{
		Scope:                 &commonv1.ResourceScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID.String()},
		EmbeddingDefinitionId: definitionID,
	})
	if err == nil || response != nil {
		t.Fatalf("GetEmbeddingDefinition without Raft quorum response=%v err=%v; want fail-closed error", response, err)
	}
	if status.Code(err) != codes.Unavailable && status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("GetEmbeddingDefinition without Raft quorum code=%s err=%v, want Unavailable or DeadlineExceeded", status.Code(err), err)
	}
}

func TestPublicEmbeddingDefinitionReadFailsClosedOnDeadlineAndUnavailableForwarding(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := graphmodel.DomainID(uuid.New())
	cluster := newAdminDefinitionRaftCluster(t, spaceID, domainID)
	scope, definitionID, _ := cluster.setUpDefinition(t)
	leader := cluster.partitionLeader(t)
	var follower consensus.NodeID
	for id := range cluster.nodes {
		if id != leader {
			follower = id
			break
		}
	}
	node := cluster.nodes[follower]
	service := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithDomainCatalog(node.catalog)
	principal := daemonauth.Principal{Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1"}
	conn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminEmbeddingDefinitionServiceServer(server, service)
	}, false)
	api := adminv1.NewAdminEmbeddingDefinitionServiceClient(conn)
	protoScope := &commonv1.ResourceScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID.String()}
	deniedService := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: false}).WithDomainCatalog(node.catalog)
	deniedConn := startAdminPublicGRPCClient(t, principal, nil, func(server *grpc.Server) {
		adminv1.RegisterAdminEmbeddingDefinitionServiceServer(server, deniedService)
	}, false)
	deniedAPI := adminv1.NewAdminEmbeddingDefinitionServiceClient(deniedConn)
	if _, err := deniedAPI.GetEmbeddingDefinition(context.Background(), &adminv1.GetEmbeddingDefinitionRequest{Scope: protoScope, EmbeddingDefinitionId: definitionID}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized follower ingress code=%s err=%v, want PermissionDenied", status.Code(err), err)
	}
	for id, candidate := range cluster.nodes {
		if calls := candidate.reader.calls.Load(); calls != 0 {
			t.Fatalf("unauthorized request reached graph backend on node %d: calls=%d", id, calls)
		}
	}

	gate := make(chan struct{})
	cluster.nodes[leader].reader.setGate(gate)
	partition, _ := node.groups.Group(consensus.PartitionGroupID(0))
	beforeReadIndex := partition.ReadDiagnostics().ReadIndexAttempts
	deadlineCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	_, err := api.GetEmbeddingDefinition(deadlineCtx, &adminv1.GetEmbeddingDefinitionRequest{Scope: protoScope, EmbeddingDefinitionId: definitionID})
	cancel()
	close(gate)
	cluster.nodes[leader].reader.setGate(nil)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("GetEmbeddingDefinition blocked forwarding code=%v err=%v, want DeadlineExceeded", status.Code(err), err)
	}
	if after := partition.ReadDiagnostics().ReadIndexAttempts; after != beforeReadIndex {
		t.Fatalf("timed-out follower ingress attempted a local read-index: before=%d after=%d", beforeReadIndex, after)
	}

	cluster.nodes[leader].backendStop()
	unavailableCtx, unavailableCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer unavailableCancel()
	_, err = api.GetEmbeddingDefinition(unavailableCtx, &adminv1.GetEmbeddingDefinitionRequest{Scope: protoScope, EmbeddingDefinitionId: definitionID})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("GetEmbeddingDefinition with unavailable leader backend code=%v err=%v, want Unavailable", status.Code(err), err)
	}
}

var _ schemaservice.DomainTransactionAuthority = (*graphservice.Module)(nil)
var _ catalogbackend.LocalRaftGraphReader = (*adminDefinitionRaftGraphReader)(nil)
