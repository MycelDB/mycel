package service

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	runtimetest "github.com/myceldb/mycel/internal/runtime/runtimetest"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

func TestHistoryCompactionRaftReplicatesRealWorkAndStopsWhenIdle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	peers := []consensus.NodeID{1, 2, 3}
	routers := map[consensus.NodeID]*consensus.LocalMessageRouter{}
	for _, id := range peers {
		routers[id] = consensus.NewLocalMessageRouter()
	}
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(nodeID consensus.NodeID) (consensus.MessageSender, bool) {
		router, ok := routers[nodeID]
		return router, ok
	})}
	modules := map[consensus.NodeID]*Module{}
	groups := map[consensus.NodeID]*consensus.MultiGroup{}
	dataDirs := map[consensus.NodeID]string{}
	for _, nodeID := range peers {
		dataDir := t.TempDir()
		dataDirs[nodeID] = dataDir
		module := NewModule()
		host := &runtimetest.Runtime{Config: runtimetest.Config{DataDir: dataDir}, LoggerValue: slog.Default()}
		if result := module.Init(ctx, host); !result.OK {
			t.Fatalf("init node %d: %v", nodeID, result.Error)
		}
		multi, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID: nodeID, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport,
			StateMachines: consensus.StateMachineFactoryFunc{
				System:    func() consensus.StateMachine { return consensus.NewSystemStateMachine() },
				Partition: func(uint32) consensus.StateMachine { return RaftStateMachine{Module: module, PartitionCount: 1} },
			}, ElectionTick: 20, HeartbeatTick: 1,
		})
		if err != nil {
			t.Fatalf("start node %d Raft: %v", nodeID, err)
		}
		module.EnableExperimentalRaft(multi, 1)
		module.EnableExperimentalRaftNetworking(nodeID, nil, backend.Client{})
		modules[nodeID], groups[nodeID] = module, multi
	}
	for _, multi := range groups {
		for _, group := range multi.Groups() {
			for _, router := range routers {
				router.Register(group)
			}
		}
	}
	var tickMu sync.Mutex
	active := map[consensus.NodeID]bool{1: true, 2: true, 3: true}
	stopTicks := make(chan struct{})
	ticksDone := make(chan struct{})
	go func() {
		defer close(ticksDone)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTicks:
				return
			case <-ticker.C:
				tickMu.Lock()
				for _, nodeID := range peers {
					if active[nodeID] {
						groups[nodeID].Tick()
					}
				}
				tickMu.Unlock()
			}
		}
	}()
	defer func() {
		close(stopTicks)
		<-ticksDone
		tickMu.Lock()
		defer tickMu.Unlock()
		for _, nodeID := range peers {
			if active[nodeID] {
				groups[nodeID].Stop()
			}
		}
	}()
	partitionLeader := func(available []consensus.NodeID) consensus.NodeID {
		var leader consensus.NodeID
		for _, nodeID := range available {
			group, ok := groups[nodeID].Group(consensus.PartitionGroupID(0))
			if !ok || group.Leader() == 0 {
				return 0
			}
			if leader == 0 {
				leader = group.Leader()
			} else if leader != group.Leader() {
				return 0
			}
		}
		return leader
	}
	if err := consensus.WaitUntil(ctx, 10*time.Millisecond, func() bool { return partitionLeader(peers) != 0 }); err != nil {
		t.Fatalf("partition leader election: %v", err)
	}
	leader := partitionLeader(peers)
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graphmodel.DomainID(uuid.New())
	maintenance, err := modules[leader].MaintenanceManager(ctx, spaceID)
	if err != nil {
		t.Fatal(err)
	}
	emptyClaimInput := storesemantic.ClaimReadyWorkInput{Limit: 1, Now: time.Now().UTC(), LeaseDuration: time.Minute, ClaimedBy: "profile-test"}
	for attempt := 0; attempt < 2; attempt++ {
		claimed, err := maintenance.ClaimReadyWork(ctx, emptyClaimInput)
		if err != nil || len(claimed) != 0 {
			t.Fatalf("empty work claim attempt %d: claimed=%+v err=%v", attempt+1, claimed, err)
		}
	}
	for _, nodeID := range peers {
		if got := workClaimCommandCount(t, modules[nodeID]); got != 0 {
			t.Fatalf("node %d recorded %d empty work.claim commands, want none", nodeID, got)
		}
	}
	for revision := uint64(1); revision <= 2; revision++ {
		if _, err := maintenance.AppendGraphDirtyEvent(ctx, domainsemantic.GraphDirtyEvent{TxnID: uuid.New(), SpaceID: spaceID, DomainIDs: []graphmodel.DomainID{domainID}, GraphRevision: revision, CommittedAt: time.Now().UTC()}); err != nil {
			t.Fatalf("append event %d through Raft: %v", revision, err)
		}
	}
	item, err := maintenance.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: domainsemantic.SemanticRuleID(uuid.New()), EmbeddingBindingKey: "local-no-call", TargetNodeID: graphmodel.NodeID(uuid.New())})
	if err != nil {
		t.Fatalf("upsert work through Raft: %v", err)
	}
	claimed, err := maintenance.ClaimReadyWork(ctx, storesemantic.ClaimReadyWorkInput{Limit: 1, Now: time.Now().UTC(), LeaseDuration: time.Minute, ClaimedBy: "profile-test"})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim work through Raft: claimed=%+v err=%v", claimed, err)
	}
	if err := consensus.WaitUntil(ctx, 10*time.Millisecond, func() bool {
		for _, nodeID := range peers {
			if workClaimCommandCount(t, modules[nodeID]) != 1 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("ready work.claim command did not apply on all replicas: %v", err)
	}
	if err := maintenance.CompleteWork(ctx, item.ID, storesemantic.WorkResult{CompletedAt: time.Now().UTC(), Generation: claimed[0].Generation}); err != nil {
		t.Fatalf("complete work through Raft: %v", err)
	}
	for _, nodeID := range peers {
		if got := historyCompactCount(t, modules[nodeID]); got != 0 {
			t.Fatalf("node %d recorded %d history.compact commands before compaction", nodeID, got)
		}
	}
	input := storesemantic.CompactHistoryInput{MaxRetainedEvents: 16, MaxRetainedCompletedWork: 0}
	if err := maintenance.CompactHistory(ctx, input); err != nil {
		t.Fatalf("real history compaction through Raft: %v", err)
	}
	assertCompactedOnAllNodes := func() {
		t.Helper()
		for _, nodeID := range peers {
			base, err := modules[nodeID].baseMaintenanceManager(ctx, spaceID)
			if err != nil {
				t.Fatalf("base maintenance manager on node %d: %v", nodeID, err)
			}
			events, err := base.ListGraphDirtyEvents(ctx)
			if err != nil || len(events) != 1 || events[0].GraphRevision != 2 {
				t.Fatalf("node %d retained events=%+v err=%v", nodeID, events, err)
			}
			items, err := base.ListDirtyWorkItems(ctx)
			if err != nil || len(items) != 0 {
				t.Fatalf("node %d retained work=%+v err=%v", nodeID, items, err)
			}
			if got := historyCompactCount(t, modules[nodeID]); got != 1 {
				t.Fatalf("node %d history.compact command count=%d, want 1", nodeID, got)
			}
		}
	}
	if err := consensus.WaitUntil(ctx, 10*time.Millisecond, func() bool {
		for _, nodeID := range peers {
			base, baseErr := modules[nodeID].baseMaintenanceManager(ctx, spaceID)
			if baseErr != nil {
				return false
			}
			events, eventsErr := base.ListGraphDirtyEvents(ctx)
			items, itemsErr := base.ListDirtyWorkItems(ctx)
			if eventsErr != nil || itemsErr != nil || len(events) != 1 || len(items) != 0 || historyCompactCount(t, modules[nodeID]) != 1 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("compaction did not converge on every replica: %v", err)
	}
	assertCompactedOnAllNodes()
	for _, nodeID := range peers {
		if _, err := modules[nodeID].MaintenanceManager(ctx, spaceID); err != nil {
			t.Fatalf("reopen maintenance wrapper on node %d: %v", nodeID, err)
		}
	}
	if err := maintenance.CompactHistory(ctx, input); err != nil {
		t.Fatalf("repeated no-op compaction: %v", err)
	}
	assertCompactedOnAllNodes()

	stoppedLeader := leader
	tickMu.Lock()
	active[stoppedLeader] = false
	groups[stoppedLeader].Stop()
	for _, router := range routers {
		router.UnregisterNode(stoppedLeader)
	}
	tickMu.Unlock()
	remaining := make([]consensus.NodeID, 0, 2)
	for _, nodeID := range peers {
		if nodeID != stoppedLeader {
			remaining = append(remaining, nodeID)
		}
	}
	if err := consensus.WaitUntil(ctx, 10*time.Millisecond, func() bool { return partitionLeader(remaining) != 0 && partitionLeader(remaining) != stoppedLeader }); err != nil {
		t.Fatalf("leader failover: %v", err)
	}
	newLeader := partitionLeader(remaining)
	maintenance, err = modules[newLeader].MaintenanceManager(ctx, spaceID)
	if err != nil {
		t.Fatal(err)
	}
	if err := maintenance.CompactHistory(ctx, input); err != nil {
		t.Fatalf("idle compaction after failover: %v", err)
	}
	assertCompactedOnAllNodes()

	for _, nodeID := range peers {
		reopened := storesemantic.NewMaintenanceManager()
		path := filepath.Join(dataDirs[nodeID], "graphs", spaceID.String(), "semantic", "maintenance")
		if err := reopened.Init(ctx, path, spaceID); err != nil {
			t.Fatalf("reopen durable compaction state for node %d: %v", nodeID, err)
		}
		events, err := reopened.ListGraphDirtyEvents(ctx)
		if err != nil || len(events) != 1 || events[0].GraphRevision != 2 {
			t.Fatalf("reopened node %d events=%+v err=%v", nodeID, events, err)
		}
		items, err := reopened.ListDirtyWorkItems(ctx)
		if err != nil || len(items) != 0 {
			t.Fatalf("reopened node %d work=%+v err=%v", nodeID, items, err)
		}
	}
}

func historyCompactCount(t *testing.T, module *Module) int {
	return appliedCommandKindCount(t, module, "-history.compact-")
}

func workClaimCommandCount(t *testing.T, module *Module) int {
	return appliedCommandKindCount(t, module, "-work.claim-")
}

func appliedCommandKindCount(t *testing.T, module *Module, marker string) int {
	t.Helper()
	f, err := os.Open(module.raftAppliedCommandsLogPath())
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		t.Fatalf("open applied-command journal: %v", err)
	}
	defer f.Close()
	count := 0
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var record struct {
			CommandID string `json:"command_id"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatalf("decode applied-command journal record: %v", err)
		}
		if strings.Contains(record.CommandID, marker) {
			count++
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return count
}
