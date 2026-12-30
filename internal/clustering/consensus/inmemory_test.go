package consensus

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/wal"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

type memoryTransport struct {
	mu     sync.RWMutex
	groups map[GroupID]map[NodeID]*Group
	drop   map[NodeID]bool
}

func newMemoryTransport() *memoryTransport {
	return &memoryTransport{groups: map[GroupID]map[NodeID]*Group{}, drop: map[NodeID]bool{}}
}

func (t *memoryTransport) register(g *Group) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.groups[g.id] == nil {
		t.groups[g.id] = map[NodeID]*Group{}
	}
	t.groups[g.id][g.nodeID] = g
}

func (t *memoryTransport) unregister(id NodeID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for groupID := range t.groups {
		delete(t.groups[groupID], id)
	}
	t.drop[id] = true
}

func (t *memoryTransport) Send(ctx context.Context, groupID GroupID, from NodeID, messages []raftpb.Message) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.drop[from] {
		return
	}
	for _, msg := range messages {
		to := NodeID(msg.To)
		if t.drop[to] {
			continue
		}
		g := t.groups[groupID][to]
		if g == nil {
			continue
		}
		m := msg
		go func() { _ = g.Step(ctx, m) }()
	}
}

func TestGroupStepCapsHeartbeatCommitPastLocalLastIndex(t *testing.T) {
	transport := newMemoryTransport()
	g, err := StartGroup(context.Background(), GroupOptions{ID: "test", NodeID: 3, Peers: []NodeID{1, 2, 3}, PartitionCount: 64, StateMachine: &MemoryStateMachine{}, Transport: transport, ElectionTick: 50, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartGroup() error = %v", err)
	}
	defer g.Stop()
	if err := g.Step(context.Background(), raftpb.Message{Type: raftpb.MsgHeartbeat, From: 1, To: 3, Term: 2, Commit: 10}); err != nil {
		t.Fatalf("Step() error = %v", err)
	}
	time.Sleep(25 * time.Millisecond)
}

type blockingStateMachine struct {
	entered chan ApplyContext
	release chan struct{}
}

func (s *blockingStateMachine) ApplyCommand(ctx context.Context, apply ApplyContext, cmd RaftCommand) error {
	s.entered <- apply
	select {
	case <-s.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type memoryCluster struct {
	mu        sync.RWMutex
	transport *memoryTransport
	groups    map[NodeID]*Group
	sms       map[NodeID]*MemoryStateMachine
	stopTick  chan struct{}
}

func newMemoryCluster(t *testing.T) *memoryCluster {
	t.Helper()
	return newMemoryClusterWithReadShutdown(t, nil)
}

func newMemoryClusterWithReadShutdown(t *testing.T, readBarrierShutdown <-chan struct{}) *memoryCluster {
	t.Helper()
	ctx := context.Background()
	transport := newMemoryTransport()
	cluster := &memoryCluster{transport: transport, groups: map[NodeID]*Group{}, sms: map[NodeID]*MemoryStateMachine{}, stopTick: make(chan struct{})}
	peers := []NodeID{1, 2, 3}
	for _, id := range peers {
		sm := &MemoryStateMachine{}
		g, err := StartGroup(ctx, GroupOptions{ID: "test", NodeID: id, Peers: peers, PartitionCount: 64, StateMachine: sm, Transport: transport, ElectionTick: 5, HeartbeatTick: 1, readBarrierShutdown: readBarrierShutdown})
		if err != nil {
			t.Fatalf("StartGroup(%d) error = %v", id, err)
		}
		cluster.groups[id] = g
		cluster.sms[id] = sm
		transport.register(g)
	}
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-cluster.stopTick:
				return
			case <-ticker.C:
				cluster.mu.RLock()
				for _, g := range cluster.groups {
					g.Tick()
				}
				cluster.mu.RUnlock()
			}
		}
	}()
	return cluster
}

func (c *memoryCluster) close() {
	close(c.stopTick)
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, g := range c.groups {
		g.Stop()
	}
}

func (c *memoryCluster) removeGroup(id NodeID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.groups, id)
}

func (c *memoryCluster) leader() *Group {
	c.mu.RLock()
	defer c.mu.RUnlock()
	leaders := map[NodeID]int{}
	for _, g := range c.groups {
		if l := g.Leader(); l != 0 {
			leaders[l]++
		}
	}
	for id, count := range leaders {
		if count >= 2 {
			return c.groups[id]
		}
	}
	return nil
}

func TestInMemoryRaftGroupElectsLeaderAndCommits(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	leader := cluster.leader()
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-1")
	result, err := leader.Propose(ctx, cmd)
	if err != nil {
		t.Fatalf("Propose() error = %v", err)
	}
	if result.Index == 0 || result.Term == 0 {
		t.Fatalf("unexpected proposal result: %+v", result)
	}
	if cluster.sms[leader.nodeID].AppliedCount() != 1 {
		t.Fatalf("leader apply count=%d want 1", cluster.sms[leader.nodeID].AppliedCount())
	}
}

func TestRaftStopReleasesPendingProposal(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 5*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatal(err)
	}
	leader := cluster.leader()
	cluster.transport.unregister(leader.nodeID) // Can't reach apply; no new quorum replies.
	proposalCtx, stopProposal := context.WithCancel(context.Background())
	defer stopProposal()
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "waiting-on-apply")
	result := make(chan error, 1)
	go func() {
		_, err := leader.Propose(proposalCtx, cmd)
		result <- err
	}()
	if err := WaitUntil(ctx, time.Millisecond, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		timing := leader.proposalTimings[cmd.CommandID]
		return timing != nil && timing.NodePropose > 0
	}); err != nil {
		t.Fatalf("proposal never reached the apply wait: %v", err)
	}
	leader.Stop()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("proposal returned %v after stop, want cancellation", err)
		}
	case <-ctx.Done():
		t.Fatal("stopped group stranded proposal even though the caller stayed live")
	}
}

func TestInMemoryRaftGroupRecoversAfterOneNodeStopped(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	oldLeader := cluster.leader()
	cluster.transport.unregister(oldLeader.nodeID)
	oldLeader.Stop()
	cluster.removeGroup(oldLeader.nodeID)
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { l := cluster.leader(); return l != nil && l.nodeID != oldLeader.nodeID }); err != nil {
		t.Fatalf("new leader election timed out: %v", err)
	}
	leader := cluster.leader()
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-after-fail")
	if _, err := leader.Propose(ctx, cmd); err != nil {
		t.Fatalf("Propose() after one node stopped error = %v", err)
	}
}

func TestPersistentRaftGroupEmptyStorageJoinExistingCatchesUp(t *testing.T) {
	transport := newMemoryTransport()
	ctx := context.Background()
	peers := []NodeID{1, 2, 3}
	dirs := map[NodeID]string{}
	groups := map[NodeID]*Group{}
	sms := map[NodeID]*MemoryStateMachine{}
	var groupsMu sync.RWMutex
	stopTick := make(chan struct{})
	defer func() {
		close(stopTick)
		groupsMu.Lock()
		defer groupsMu.Unlock()
		for _, g := range groups {
			g.Stop()
		}
	}()
	for _, id := range peers {
		dirs[id] = t.TempDir()
		store, err := NewPersistentStorage(dirs[id])
		if err != nil {
			t.Fatalf("NewPersistentStorage(%d) error = %v", id, err)
		}
		sm := &MemoryStateMachine{}
		g, err := StartGroup(ctx, GroupOptions{ID: "test", NodeID: id, Peers: peers, PartitionCount: 64, StateMachine: sm, Transport: transport, Storage: store, ReplayCommittedEntries: true, ElectionTick: 5, HeartbeatTick: 1})
		if err != nil {
			t.Fatalf("StartGroup(%d) error = %v", id, err)
		}
		groupsMu.Lock()
		groups[id] = g
		sms[id] = sm
		groupsMu.Unlock()
		transport.register(g)
	}
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTick:
				return
			case <-ticker.C:
				groupsMu.RLock()
				for _, g := range groups {
					g.Tick()
				}
				groupsMu.RUnlock()
			}
		}
	}()
	leader := func() *Group {
		groupsMu.RLock()
		defer groupsMu.RUnlock()
		leaders := map[NodeID]int{}
		for _, g := range groups {
			if l := g.Leader(); l != 0 {
				leaders[l]++
			}
		}
		for id, count := range leaders {
			if count >= 2 {
				return groups[id]
			}
		}
		return nil
	}
	waitCtx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	waitLeader := func() *Group {
		t.Helper()
		var out *Group
		if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool { out = leader(); return out != nil }); err != nil {
			t.Fatalf("leader election timed out: %v", err)
		}
		return out
	}
	waitLeader()
	for i := 0; i < 3; i++ {
		cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-before-wipe-"+string(rune('0'+i)))
		if _, err := waitLeader().Propose(waitCtx, cmd); err != nil {
			t.Fatalf("Propose(before wipe %d) error = %v", i, err)
		}
	}
	if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool {
		for _, sm := range sms {
			if sm.AppliedCount() < 3 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("initial commands did not apply everywhere: %v", err)
	}
	wipedID := NodeID(3)
	transport.unregister(wipedID)
	groupsMu.Lock()
	groups[wipedID].Stop()
	delete(groups, wipedID)
	delete(sms, wipedID)
	groupsMu.Unlock()
	if err := os.RemoveAll(dirs[wipedID]); err != nil {
		t.Fatalf("RemoveAll(wiped dir) error = %v", err)
	}
	if err := os.MkdirAll(dirs[wipedID], 0o755); err != nil {
		t.Fatalf("MkdirAll(wiped dir) error = %v", err)
	}
	for i := 0; i < 3; i++ {
		cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-while-wiped-"+string(rune('0'+i)))
		if _, err := waitLeader().Propose(waitCtx, cmd); err != nil {
			t.Fatalf("Propose(while wiped %d) error = %v", i, err)
		}
	}
	store, err := NewPersistentStorage(dirs[wipedID])
	if err != nil {
		t.Fatalf("rejoin NewPersistentStorage() error = %v", err)
	}
	rejoinedSM := &MemoryStateMachine{}
	rejoined, err := StartGroup(ctx, GroupOptions{ID: "test", NodeID: wipedID, Peers: peers, PartitionCount: 64, StateMachine: rejoinedSM, Transport: transport, Storage: store, ReplayCommittedEntries: true, JoinExisting: true, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("rejoin StartGroup() error = %v", err)
	}
	groupsMu.Lock()
	groups[wipedID] = rejoined
	sms[wipedID] = rejoinedSM
	groupsMu.Unlock()
	transport.mu.Lock()
	delete(transport.drop, wipedID)
	transport.mu.Unlock()
	transport.register(rejoined)

	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-after-rejoin")
	if _, err := waitLeader().Propose(waitCtx, cmd); err != nil {
		t.Fatalf("Propose(after rejoin) error = %v", err)
	}

	if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool { return rejoinedSM.AppliedCount() >= 7 }); err != nil {
		term, commit, applied := rejoined.Progress()
		last, snap := rejoined.StorageProgress()
		t.Fatalf("wiped same-ID rejoin did not catch up: applied_commands=%d term=%d commit=%d applied=%d last=%d snapshot=%d err=%v", rejoinedSM.AppliedCount(), term, commit, applied, last, snap, err)
	}
}

func TestInMemoryRaftGroupUnavailableWithoutQuorum(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	leader := cluster.leader()
	stopped := 0
	for id, g := range cluster.groups {
		if id == leader.nodeID || stopped >= 2 {
			continue
		}
		cluster.transport.unregister(id)
		g.Stop()
		cluster.removeGroup(id)
		stopped++
	}
	proposalCtx, proposalCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer proposalCancel()
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-no-quorum")
	if _, err := leader.Propose(proposalCtx, cmd); err == nil {
		t.Fatal("expected proposal without quorum to fail")
	}
}

func TestGroupLinearizableReadSucceedsOnLeader(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	leader := cluster.leader()
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-before-read")
	proposal, err := leader.Propose(ctx, cmd)
	if err != nil {
		t.Fatalf("Propose() error = %v", err)
	}
	read, err := leader.LinearizableRead(ctx)
	if err != nil {
		t.Fatalf("LinearizableRead() error = %v", err)
	}
	if read.Index < proposal.Index || read.Term == 0 {
		t.Fatalf("LinearizableRead()=%#v proposal=%#v", read, proposal)
	}
	_, _, applied := leader.Progress()
	if applied < read.Index {
		t.Fatalf("applied=%d readIndex=%d; read returned before apply", applied, read.Index)
	}
	diag := leader.ReadDiagnostics()
	if diag.ReadIndexAttempts != 1 || diag.ReadIndexSuccesses != 1 || diag.ReadIndexFailures != 0 || diag.LastReadIndex != read.Index || diag.LastAppliedWaitSuccess != read.Index {
		t.Fatalf("ReadDiagnostics()=%#v", diag)
	}
}

func TestGroupLinearizableReplicaReadSucceedsOnFollower(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	leader := cluster.leader()
	var follower *Group
	for id, group := range cluster.groups {
		if id != leader.nodeID {
			follower = group
			break
		}
	}
	if follower == nil {
		t.Fatal("expected follower")
	}
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return follower.Leader() == leader.nodeID }); err != nil {
		t.Fatalf("follower did not learn leader: %v", err)
	}
	proposal, err := leader.Propose(ctx, NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-before-replica-read"))
	if err != nil {
		t.Fatalf("Propose() error = %v", err)
	}
	read, err := follower.LinearizableReplicaRead(ctx)
	if err != nil {
		t.Fatalf("LinearizableReplicaRead() error = %v", err)
	}
	if read.Index < proposal.Index || read.Term == 0 {
		t.Fatalf("LinearizableReplicaRead()=%#v proposal=%#v", read, proposal)
	}
	_, _, applied := follower.Progress()
	if applied < read.Index {
		t.Fatalf("follower applied=%d readIndex=%d; read returned before apply", applied, read.Index)
	}
	if diag := follower.ReadDiagnostics(); diag.ReadIndexAttempts != 1 || diag.ReadIndexSuccesses != 1 || diag.ReadIndexFailures != 0 {
		t.Fatalf("follower ReadDiagnostics()=%#v", diag)
	}
}

func TestGroupLinearizableReadRejectsFollowerAndNoLeader(t *testing.T) {
	transport := newMemoryTransport()
	noLeader, err := StartGroup(context.Background(), GroupOptions{ID: "test", NodeID: 1, Peers: []NodeID{1, 2, 3}, PartitionCount: 64, StateMachine: &MemoryStateMachine{}, Transport: transport, ElectionTick: 50, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartGroup() error = %v", err)
	}
	defer noLeader.Stop()
	if _, err := noLeader.LinearizableRead(context.Background()); !errors.Is(err, ErrNoLeader) {
		t.Fatalf("LinearizableRead(no leader) error=%v want ErrNoLeader", err)
	}
	if diag := noLeader.ReadDiagnostics(); diag.ReadIndexNoLeader != 1 || diag.ReadIndexFailures != 1 {
		t.Fatalf("no leader ReadDiagnostics()=%#v", diag)
	}

	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	leader := cluster.leader()
	var follower *Group
	for id, g := range cluster.groups {
		if id != leader.nodeID {
			follower = g
			break
		}
	}
	if follower == nil {
		t.Fatal("expected follower")
	}
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return follower.Leader() == leader.nodeID }); err != nil {
		t.Fatalf("follower did not learn leader: %v", err)
	}
	if _, err := follower.LinearizableRead(ctx); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("LinearizableRead(follower) error=%v want ErrNotLeader", err)
	}
	if diag := follower.ReadDiagnostics(); diag.ReadIndexNotLeader != 1 || diag.ReadIndexFailures != 1 {
		t.Fatalf("follower ReadDiagnostics()=%#v", diag)
	}
}

func TestGroupWaitAppliedWaitsForStateMachineApplyCompletion(t *testing.T) {
	ctx := context.Background()
	transport := newMemoryTransport()
	sm := &blockingStateMachine{entered: make(chan ApplyContext, 1), release: make(chan struct{})}
	g, err := StartGroup(ctx, GroupOptions{ID: "test", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 64, StateMachine: sm, Transport: transport, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartGroup() error = %v", err)
	}
	defer g.Stop()
	transport.register(g)
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.Campaign(waitCtx); err != nil {
		t.Fatalf("Campaign() error = %v", err)
	}
	if err := WaitUntil(waitCtx, 10*time.Millisecond, func() bool { g.Tick(); return g.Leader() == 1 }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	proposeErr := make(chan error, 1)
	go func() {
		_, err := g.Propose(waitCtx, NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "cmd-blocked-apply"))
		proposeErr <- err
	}()
	var apply ApplyContext
	select {
	case apply = <-sm.entered:
	case <-waitCtx.Done():
		t.Fatalf("state machine apply did not start: %v", waitCtx.Err())
	}
	shortCtx, shortCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer shortCancel()
	if err := g.WaitApplied(shortCtx, apply.RaftIndex); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitApplied() while apply blocked error=%v want DeadlineExceeded", err)
	}
	close(sm.release)
	if err := <-proposeErr; err != nil {
		t.Fatalf("Propose() error = %v", err)
	}
	if err := g.WaitApplied(waitCtx, apply.RaftIndex); err != nil {
		t.Fatalf("WaitApplied() after apply release error=%v", err)
	}
}

func TestShutdownReleasesPendingReadBarriersWithoutStoppingRaft(t *testing.T) {
	shutdown := make(chan struct{})
	cluster := newMemoryClusterWithReadShutdown(t, shutdown)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 5*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatal(err)
	}
	leader := cluster.leader()
	if _, err := leader.LinearizableRead(ctx); err != nil {
		t.Fatalf("read before shutdown = %v", err)
	}
	cluster.transport.mu.Lock()
	cluster.transport.drop[leader.nodeID] = true // No peer can answer the next ReadIndex.
	cluster.transport.mu.Unlock()
	result := make(chan error, 1)
	go func() {
		_, err := leader.LinearizableRead(t.Context())
		result <- err
	}()
	if err := WaitUntil(ctx, time.Millisecond, func() bool {
		leader.mu.Lock()
		defer leader.mu.Unlock()
		return len(leader.readWaiters) == 1
	}); err != nil {
		t.Fatalf("read did not reach its quorum wait: %v", err)
	}
	close(shutdown)
	select {
	case err := <-result:
		if !errors.Is(err, ErrReadBarrierShutdown) {
			t.Fatalf("in-flight read returned %v, want shutdown error", err)
		}
	case <-ctx.Done():
		t.Fatal("read barrier remained blocked after shutdown")
	}
	if _, err := leader.LinearizableRead(ctx); !errors.Is(err, ErrReadBarrierShutdown) {
		t.Fatalf("new read returned %v, want shutdown error", err)
	}
	leader.mu.Lock()
	waiters := len(leader.readWaiters)
	leader.mu.Unlock()
	if waiters != 0 || !leader.ReadinessState().Unusable {
		t.Fatalf("shutdown left %d waiters, or advertised read readiness", waiters)
	}

	cluster.transport.mu.Lock()
	delete(cluster.transport.drop, leader.nodeID)
	cluster.transport.mu.Unlock()
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), "apply-after-read-shutdown")
	applied, err := leader.Propose(ctx, cmd)
	if err != nil {
		t.Fatalf("read shutdown interrupted Raft apply: %v", err)
	}
	if err := leader.WaitApplied(ctx, applied.Index); err != nil {
		t.Fatalf("ordinary apply waiter refused after read shutdown: %v", err)
	}
	if err := leader.waitApplied(ctx, applied.Index+1, true); !errors.Is(err, ErrReadBarrierShutdown) {
		t.Fatalf("read barrier waiting on local apply returned %v, want shutdown error", err)
	}
}

func TestGroupLinearizableReadWithoutQuorumTimesOutAndCleansWaiter(t *testing.T) {
	cluster := newMemoryCluster(t)
	defer cluster.close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := WaitUntil(ctx, 20*time.Millisecond, func() bool { return cluster.leader() != nil }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	leader := cluster.leader()
	stopped := 0
	for id, g := range cluster.groups {
		if id == leader.nodeID || stopped >= 2 {
			continue
		}
		cluster.transport.unregister(id)
		g.Stop()
		cluster.removeGroup(id)
		stopped++
	}
	readCtx, readCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer readCancel()
	if _, err := leader.LinearizableRead(readCtx); err == nil {
		t.Fatal("expected LinearizableRead without quorum to fail")
	}
	leader.mu.Lock()
	waiters := len(leader.readWaiters)
	leader.mu.Unlock()
	if waiters != 0 {
		t.Fatalf("read waiters after timeout=%d want 0", waiters)
	}
	if diag := leader.ReadDiagnostics(); diag.ReadIndexAttempts != 1 || diag.ReadIndexFailures != 1 || diag.ReadIndexTimeouts != 1 {
		t.Fatalf("ReadDiagnostics()=%#v", diag)
	}
}
