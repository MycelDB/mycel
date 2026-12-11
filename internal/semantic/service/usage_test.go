package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	clusterbackend "github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	clustermodel "github.com/myceldb/mycel/internal/clustering/model"
	clusterpb "github.com/myceldb/mycel/internal/gen/mycel/cluster/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	daemonconfig "github.com/myceldb/mycel/internal/runtime/runtimetest"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	"github.com/myceldb/mycel/internal/semantic/vectorstore"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	usage "github.com/myceldb/mycel/internal/usage/service"
	"google.golang.org/grpc"
)

type usageTestCatalog struct {
	space   domainspace.SpaceID
	domains map[graph.DomainID]domainspace.SpaceID
}

func (c usageTestCatalog) GetSpace(_ context.Context, id string) (domainspace.Space, error) {
	if id != c.space.String() {
		return domainspace.Space{}, fmt.Errorf("missing space")
	}
	return domainspace.Space{SpaceID: c.space}, nil
}

func (c usageTestCatalog) GetDomain(_ context.Context, id string) (graph.Domain, error) {
	parsed := uuid.MustParse(id)
	if space, ok := c.domains[parsed]; ok {
		return graph.Domain{ID: parsed, SpaceID: space}, nil
	}
	return graph.Domain{}, fmt.Errorf("missing domain")
}

func TestSemanticUsageSnapshotsAndReconciliation(t *testing.T) {
	ctx := context.Background()
	host := testRuntime(t, daemonconfig.SemanticMaintenanceConfig{})
	space, domain, other, foreign := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	catalog := usageTestCatalog{space: space, domains: map[graph.DomainID]domainspace.SpaceID{domain: space, other: space, foreign: uuid.New()}}
	m := NewModule().WithUsageSpaceCatalog(catalog)
	if result := m.Init(ctx, host); !result.OK {
		t.Fatal(result.Error)
	}
	u := usage.NewModule().WithSemanticUsageReader(m)
	if result := u.Init(ctx, host); !result.OK {
		t.Fatal(result.Error)
	}
	if err := u.CompleteRebuild(ctx, nil, usage.Revision{}); err != nil {
		t.Fatal(err)
	}
	spaceScope := usage.SpaceScope(space.String())
	domainScope := usage.DomainScope(space.String(), domain.String())
	get := func(scope usage.Scope, inclusion usage.DomainInclusionMode) usage.Snapshot {
		t.Helper()
		s, err := u.Snapshot(ctx, usage.SnapshotRequest{Scope: scope, DomainInclusion: inclusion, MetricNames: []string{usage.MetricSemanticLiveVectorRecordCount}, RequireQuotaSafe: true, MaxStaleness: time.Minute})
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	assertCount := func(s usage.Snapshot, want uint64) {
		t.Helper()
		if !s.QuotaSafeComplete || len(s.Metrics) != 1 || s.Metrics[0].Value != want || !s.Metrics[0].QuotaSafe || s.Metrics[0].HardLimitEligible || s.Metrics[0].Authority != usage.AuthorityStateMachineExact || s.Revision.Token == "" || s.ObservedAt.IsZero() {
			t.Fatalf("wanted verified semantic count %d, got %+v", want, s)
		}
	}
	assertBlocked := func(s usage.Snapshot, state usage.AccountingState) {
		t.Helper()
		if s.QuotaSafeComplete || len(s.Metrics) != 0 || s.State != state || len(s.Blockers) != 1 || s.Blockers[0].Metric != usage.MetricSemanticLiveVectorRecordCount {
			t.Fatalf("wanted %s without a semantic count, got %+v", state, s)
		}
	}
	assertCount(get(spaceScope, ""), 0)
	assertCount(get(domainScope, ""), 0)
	assertBlocked(get(usage.DomainScope(space.String(), foreign.String()), ""), usage.AccountingStateUnavailable)
	assertBlocked(get(usage.SpaceScope(uuid.NewString()), ""), usage.AccountingStateUnavailable)
	if _, err := os.Stat(m.spaceSemanticDir(space)); !os.IsNotExist(err) {
		t.Fatalf("empty accounting read initialized a semantic catalog: %v", err)
	}

	store := addUsageStoreLocal(t, m)
	// A disabled rule retains two bindings, one of them disabled too. The
	// same node in distinct bindings consumes two persisted records.
	rule := addUsageRuleLocal(t, m, space, domain, store, "retained", false, "search", "disabled")
	backend := m.localVectorBackend()
	node := uuid.New()
	persistUsageRecord(t, backend, rule, store, "search", node, 1)
	search := persistUsageRecord(t, backend, rule, store, "search", node, 2)
	assertBlocked(get(spaceScope, ""), usage.AccountingStateStale) // second binding is missing
	persistUsageRecord(t, backend, rule, store, "disabled", node, 2)
	assertCount(get(spaceScope, ""), 2)
	assertCount(get(domainScope, ""), 2)
	assertCount(get(spaceScope, usage.DomainInclusionSystemOnly), 0)
	assertCount(get(usage.DomainScope(space.String(), other.String()), ""), 0)
	if _, err := backend.Delete(ctx, vectorstore.DeleteInput{SpaceID: space, DomainID: domain, SemanticRuleID: rule.ID, SemanticIndexID: rule.ID, EmbeddingBindingKey: "search", NodeID: node, SourceMode: search.SourceMode, VectorStoreID: store, TargetRecordID: search.ID, SourceGraphRevision: 3, SemanticGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	assertCount(get(spaceScope, usage.DomainInclusionRetainedAll), 1)

	otherRule := addUsageRuleLocal(t, m, space, other, store, "other", true, "search")
	if _, err := backend.RebuildSearchIndex(ctx, vectorstore.SearchIndexKey{SpaceID: space, DomainID: other, SemanticRuleID: otherRule.ID, EmbeddingBindingKey: "search", VectorStoreID: store}, vectorstore.RebuildLimit{SemanticGeneration: 1}); err != nil {
		t.Fatal(err)
	}
	assertCount(get(spaceScope, ""), 1)
	assertCount(get(usage.DomainScope(space.String(), other.String()), ""), 0)
	persistUsageRecord(t, backend, otherRule, store, "search", node, 4)
	ready := get(spaceScope, "")
	assertCount(ready, 2)
	if health := u.Health(ctx, usage.HealthRequest{Scope: spaceScope}); !health.QuotaSafeReady {
		t.Fatalf("expected verified health: %+v", health)
	}
	// A new module reads exactly the same durable count and semantic revision.
	restarted := NewModule().WithUsageSpaceCatalog(catalog)
	restartedHost := daemonconfig.New(host.Config, host.Log(), "", nil)
	if result := restarted.Init(ctx, restartedHost); !result.OK {
		t.Fatal(result.Error)
	}
	u.WithSemanticUsageReader(restarted)
	s, err := u.Snapshot(ctx, usage.SnapshotRequest{Scope: spaceScope, MetricNames: []string{usage.MetricSemanticLiveVectorRecordCount}, MinimumRevision: ready.Revision})
	if err != nil || s.Revision.Token != ready.Revision.Token {
		t.Fatalf("semantic revision did not survive init: %+v / %v", s, err)
	}
	assertCount(s, 2)

	mgr, err := m.SpaceManager(ctx, space)
	if err != nil {
		t.Fatal(err)
	}
	setRebuild := func(state string) {
		t.Helper()
		if _, err := mgr.UpsertSemanticRuleState(ctx, domainsemantic.SemanticRuleState{SemanticRuleID: otherRule.ID, ReliabilityByBinding: map[string]domainsemantic.SemanticReliabilityState{"search": {SemanticGeneration: 1, RebuildState: state}}}); err != nil {
			t.Fatal(err)
		}
	}
	setRebuild("running")
	assertBlocked(get(spaceScope, ""), usage.AccountingStateRebuilding)
	assertCount(get(domainScope, ""), 1) // failure in another domain cannot contaminate this scope
	setRebuild("completed")
	assertCount(get(spaceScope, ""), 2)
	segment := filepath.Join(host.DataDir(), "graphs", space.String(), "semantic", "indexes", otherRule.ID.String(), "records", "embeddings-000001.kvec")
	if err := os.Remove(segment); err != nil {
		t.Fatal(err)
	}
	assertBlocked(get(spaceScope, ""), usage.AccountingStateUnavailable)
	assertCount(get(domainScope, ""), 1)
	if health := u.Health(ctx, usage.HealthRequest{Scope: spaceScope}); health.QuotaSafeReady || health.State != usage.AccountingStateUnavailable || len(health.Blockers) != 1 {
		t.Fatalf("partial space verification must block health: %+v", health)
	}
	if _, err := os.Stat(segment); !os.IsNotExist(err) {
		t.Fatalf("usage verification recreated a missing ledger: %v", err)
	}
}

func TestSemanticUsageRaftRequiresCurrentOwnerAndCompleteRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	space, domain := uuid.New(), uuid.New()
	catalog := usageTestCatalog{space: space, domains: map[graph.DomainID]domainspace.SpaceID{domain: space}}
	peers := []consensus.NodeID{1, 2, 3}
	router := consensus.NewLocalMessageRouter()
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) { return router, true })}
	modules := map[consensus.NodeID]*Module{}
	groups := map[consensus.NodeID]*consensus.MultiGroup{}
	servers := map[consensus.NodeID]*grpc.Server{}
	addrs := make([]string, len(peers))
	for _, id := range peers {
		m := NewModule().WithUsageSpaceCatalog(catalog)
		if result := m.Init(ctx, testRuntime(t, daemonconfig.SemanticMaintenanceConfig{})); !result.OK {
			t.Fatal(result.Error)
		}
		mg, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{NodeID: id, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport, StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() }, Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: m, PartitionCount: 1} }}, ElectionTick: 5, HeartbeatTick: 1})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(mg.Stop)
		for _, group := range mg.Groups() {
			router.Register(group)
		}
		modules[id], groups[id] = m, mg
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		t.Cleanup(srv.Stop)
		backend := clusterbackend.NewService(clustermodel.NodeIdentity{}, clustermodel.NodeStateClustered, nil)
		backend.SemanticReader = m
		clusterpb.RegisterClusterBackendServiceServer(srv, backend)
		servers[id], addrs[int(id)-1] = srv, listener.Addr().String()
		go func() { _ = srv.Serve(listener) }()
	}
	for _, id := range peers {
		modules[id].EnableExperimentalRaft(groups[id], 1)
		modules[id].EnableExperimentalRaftNetworking(id, addrs, clusterbackend.Client{AuthToken: "test-only"})
	}
	var leader consensus.NodeID
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, func() {
		for _, mg := range groups {
			mg.Tick()
		}
	}, func() bool {
		partition, _ := groups[1].Group(consensus.PartitionGroupID(0))
		leader = partition.Leader()
		if leader == 0 {
			return false
		}
		for _, group := range groups {
			p, _ := group.Group(consensus.PartitionGroupID(0))
			s, _ := group.Group(consensus.SystemGroupID)
			if p.Leader() != leader || s.Leader() == 0 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	follower := consensus.NodeID(1)
	if follower == leader {
		follower = 2
	}
	// Seed the leader-local durable data as a fixture; leave replicas empty to
	// prove an unsuccessful owner read cannot fall back to counting a replica.
	owner := modules[leader]
	store := addUsageStoreLocal(t, owner)
	rule := addUsageRuleLocal(t, owner, space, domain, store, "cluster", true, "search")
	persistUsageRecord(t, owner.localVectorBackend(), rule, store, "search", uuid.New(), 1)
	leasedCtx, err := owner.bindSemanticOperationLeadership(ctx, space)
	if err != nil {
		t.Fatal(err)
	}
	read := func() (usage.SemanticUsageReading, error) {
		return modules[follower].ReadSemanticUsage(ctx, usage.SpaceScope(space.String()), "")
	}
	if got, err := read(); err != nil || got.State != usage.AccountingStateStale || got.Revision != "" {
		t.Fatalf("unleased leader returned usage: %+v / %v", got, err)
	}
	if err := owner.saveProjectionLease(leasedCtx, space, rule.ID, "search", 1, "", 1); err != nil {
		t.Fatal(err)
	}
	if got, err := read(); err != nil || got.State != usage.AccountingStateReady || got.Value != 1 {
		t.Fatalf("forwarded exact result: %+v / %v", got, err)
	}
	payload, err := json.Marshal(raftSemanticReadRequest{Op: "read_vector_usage_v1", SpaceID: space, Usage: &semanticUsageScope{}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := owner.ExecuteLocalRaftSemanticRead(ctx, uuid.NewString(), payload); err == nil {
		t.Fatal("accepted a mismatching transport scope")
	}
	if _, err := modules[follower].ExecuteLocalRaftSemanticRead(ctx, space.String(), payload); err == nil {
		t.Fatal("served a leader-only report on a follower")
	}
	servers[leader].Stop()
	if got, err := read(); err == nil || got.State == usage.AccountingStateReady || got.Value != 0 {
		t.Fatalf("partial cluster read exposed a total: %+v / %v", got, err)
	}
}

func addUsageStoreLocal(t *testing.T, m *Module) uuid.UUID {
	t.Helper()
	store, err := m.globalBase.UpsertVectorStore(context.Background(), domainsemantic.VectorStoreBackend{Key: "usage-fixture", Name: "usage fixture", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	return store.ID
}

func addUsageRuleLocal(t *testing.T, m *Module, space, domain, store uuid.UUID, name string, enabled bool, bindings ...string) domainsemantic.SemanticGenerationRule {
	t.Helper()
	ctx := context.Background()
	mgr, err := m.baseSpaceManager(ctx, space)
	if err != nil {
		t.Fatal(err)
	}
	seedTestIntelligenceProfile(t, ctx, mgr, space)
	rule := domainsemantic.SemanticGenerationRule{ID: uuid.New(), SpaceID: space, DomainID: domain, Key: name, Enabled: enabled, Selector: domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}}, Source: domainsemantic.SemanticSourceAssemblyPolicy{Mode: domainsemantic.SemanticSourceSelf}}
	for _, binding := range bindings {
		rule.Embeddings = append(rule.Embeddings, domainsemantic.SemanticEmbeddingBinding{Key: binding, Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: store, Enabled: binding != "disabled"})
	}
	rule, err = mgr.UpsertSemanticRule(ctx, rule)
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

func persistUsageRecord(t *testing.T, backend vectorstore.MycelFileBackend, rule domainsemantic.SemanticGenerationRule, store uuid.UUID, binding string, node uuid.UUID, revision uint64) domainsemantic.AdvancedEmbeddingRecord {
	t.Helper()
	record, err := backend.Upsert(context.Background(), domainsemantic.AdvancedEmbeddingRecord{SpaceID: rule.SpaceID, DomainID: rule.DomainID, SemanticRuleID: rule.ID, SemanticIndexID: rule.ID, EmbeddingBindingKey: binding, NodeID: node, SourceMode: "self", ModelEndpointID: uuid.New(), ModelID: uuid.New(), VectorStoreID: store, VectorSpaceKey: "fixture/3", SourceGraphRevision: revision, SemanticGeneration: 1, Vector: []float64{1, 0, 0}})
	if err != nil {
		t.Fatal(err)
	}
	return record
}
