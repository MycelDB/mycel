package consensus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/wal"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

type countingSnapshotStateMachine struct {
	mu    sync.Mutex
	count int
}

func (s *countingSnapshotStateMachine) ApplyCommand(ctx context.Context, apply ApplyContext, cmd RaftCommand) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count++
	return nil
}

func (s *countingSnapshotStateMachine) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(struct {
		Count int `json:"count"`
	}{Count: s.count})
}

func (s *countingSnapshotStateMachine) RestoreSnapshot(data []byte) error {
	var payload struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(data, &payload); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.count = payload.Count
	return nil
}

func (s *countingSnapshotStateMachine) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

type failingSnapshotStateMachine struct {
	countingSnapshotStateMachine
	err error
}

func (s *failingSnapshotStateMachine) Snapshot() ([]byte, error) {
	return nil, s.err
}

type blockingSnapshotStateMachine struct {
	countingSnapshotStateMachine
	snapshotStarted chan struct{}
	snapshotRelease chan struct{}
	startedOnce     sync.Once
	applied         chan string
}

func (s *blockingSnapshotStateMachine) ApplyCommand(ctx context.Context, apply ApplyContext, cmd RaftCommand) error {
	if err := s.countingSnapshotStateMachine.ApplyCommand(ctx, apply, cmd); err != nil {
		return err
	}
	s.applied <- cmd.CommandID
	return nil
}

func (s *blockingSnapshotStateMachine) Snapshot() ([]byte, error) {
	s.startedOnce.Do(func() { close(s.snapshotStarted) })
	<-s.snapshotRelease
	return s.countingSnapshotStateMachine.Snapshot()
}

func TestCreateSnapshotFailureDoesNotCompactRaftLog(t *testing.T) {
	transport := newMemoryTransport()
	store, err := NewPersistentStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	injected := errors.New("incomplete state-machine snapshot")
	sm := &failingSnapshotStateMachine{err: injected}
	g, err := StartGroup(context.Background(), GroupOptions{ID: "snapshot-failure-no-compaction", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: sm, Transport: transport, Storage: store, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatal(err)
	}
	transport.register(g)
	defer g.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.Campaign(ctx); err != nil {
		t.Fatal(err)
	}
	if err := WaitUntil(ctx, 10*time.Millisecond, func() bool { g.Tick(); return g.Leader() == 1 }); err != nil {
		t.Fatal(err)
	}
	if _, err := g.Propose(ctx, NewCommand(CommandScopeSystem, wal.RecordType("test.count"), []byte(`{}`), "no-compact-1")); err != nil {
		t.Fatal(err)
	}
	firstBefore, err := store.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.CreateSnapshot(0, true); !errors.Is(err, injected) {
		t.Fatalf("CreateSnapshot() error = %v, want injected failure", err)
	}
	firstAfter, err := store.FirstIndex()
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if firstAfter != firstBefore || snapshot.Metadata.Index != 0 {
		t.Fatalf("failed snapshot compacted state: first index %d -> %d, snapshot index %d", firstBefore, firstAfter, snapshot.Metadata.Index)
	}
}

func TestCreateSnapshotSerializesStateMachineApplyAndTailReplay(t *testing.T) {
	transport := newMemoryTransport()
	store, err := NewPersistentStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	sm := &blockingSnapshotStateMachine{snapshotStarted: make(chan struct{}), snapshotRelease: make(chan struct{}), applied: make(chan string, 2)}
	g, err := StartGroup(context.Background(), GroupOptions{ID: "snapshot-apply-barrier", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: sm, Transport: transport, Storage: store, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatal(err)
	}
	transport.register(g)
	var releaseOnce sync.Once
	defer func() {
		releaseOnce.Do(func() { close(sm.snapshotRelease) })
		g.Stop()
	}()
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.Campaign(waitCtx); err != nil {
		t.Fatal(err)
	}
	if err := WaitUntil(waitCtx, 10*time.Millisecond, func() bool { g.Tick(); return g.Leader() == 1 }); err != nil {
		t.Fatal(err)
	}
	firstData, err := EncodeCommand(NewCommand(CommandScopeSystem, wal.RecordType("test.count"), []byte(`{}`), "barrier-1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.node.Propose(waitCtx, firstData); err != nil {
		t.Fatal(err)
	}
	if applied := <-sm.applied; applied != "barrier-1" {
		t.Fatalf("first applied command = %q", applied)
	}

	snapshotResult := make(chan error, 1)
	go func() {
		_, err := g.CreateSnapshot(0, false)
		snapshotResult <- err
	}()
	select {
	case <-sm.snapshotStarted:
	case <-waitCtx.Done():
		t.Fatal(waitCtx.Err())
	}
	secondData, err := EncodeCommand(NewCommand(CommandScopeSystem, wal.RecordType("test.count"), []byte(`{}`), "barrier-2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.node.Propose(waitCtx, secondData); err != nil {
		t.Fatal(err)
	}
	select {
	case commandID := <-sm.applied:
		t.Fatalf("command %q applied while state-machine snapshot was in progress", commandID)
	case <-time.After(100 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(sm.snapshotRelease) })
	if err := <-snapshotResult; err != nil {
		t.Fatalf("CreateSnapshot() error = %v", err)
	}
	if applied := <-sm.applied; applied != "barrier-2" {
		t.Fatalf("second applied command = %q", applied)
	}
	snap, err := store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	var captured struct {
		Count int `json:"count"`
	}
	if err := json.Unmarshal(snap.Data, &captured); err != nil {
		t.Fatal(err)
	}
	if captured.Count != 1 || sm.Count() != 2 {
		t.Fatalf("snapshot count = %d, live count = %d; want 1 and 2", captured.Count, sm.Count())
	}
	g.Stop()

	reopened, err := NewPersistentStorage(store.dir)
	if err != nil {
		t.Fatal(err)
	}
	restored := &countingSnapshotStateMachine{}
	g2, err := StartGroup(context.Background(), GroupOptions{ID: "snapshot-apply-barrier", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: restored, Transport: transport, Storage: reopened, ReplayCommittedEntries: true, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer g2.Stop()
	if restored.Count() != 2 {
		t.Fatalf("restored count = %d, want snapshotted state plus one tail command", restored.Count())
	}
}

func TestStartGroupRestoresSnapshotWithoutReplayingSnapshottedEntries(t *testing.T) {
	transport := newMemoryTransport()
	store, err := NewPersistentStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewPersistentStorage() error = %v", err)
	}
	sm := &countingSnapshotStateMachine{}
	g, err := StartGroup(context.Background(), GroupOptions{ID: "snapshot-replay", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: sm, Transport: transport, Storage: store, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("StartGroup() error = %v", err)
	}
	transport.register(g)
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.Campaign(waitCtx); err != nil {
		t.Fatalf("Campaign() error = %v", err)
	}
	if err := WaitUntil(waitCtx, 10*time.Millisecond, func() bool { g.Tick(); return g.Leader() == 1 }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	cmd := NewCommand(CommandScopeSystem, wal.RecordType("test.count"), []byte(`{}`), "count-1")
	if _, err := g.Propose(waitCtx, cmd); err != nil {
		t.Fatalf("Propose() error = %v", err)
	}
	if sm.Count() != 1 {
		t.Fatalf("count after propose=%d want 1", sm.Count())
	}
	if _, err := g.CreateSnapshot(0, false); err != nil {
		t.Fatalf("CreateSnapshot() error = %v", err)
	}
	g.Stop()

	reopened, err := NewPersistentStorage(store.dir)
	if err != nil {
		t.Fatalf("reopen NewPersistentStorage() error = %v", err)
	}
	restored := &countingSnapshotStateMachine{}
	g2, err := StartGroup(context.Background(), GroupOptions{ID: "snapshot-replay", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: restored, Transport: transport, Storage: reopened, ReplayCommittedEntries: true, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("restart StartGroup() error = %v", err)
	}
	defer g2.Stop()
	transport.register(g2)
	for i := 0; i < 5; i++ {
		g2.Tick()
		time.Sleep(10 * time.Millisecond)
	}
	if restored.Count() != 1 {
		t.Fatalf("restored count=%d want 1; snapshotted entries were replayed", restored.Count())
	}
}

func TestAutomaticSnapshotCompactsLogAndRestoresAppliedState(t *testing.T) {
	transport := newMemoryTransport()
	store, err := NewPersistentStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewPersistentStorage() error = %v", err)
	}
	sm := &countingSnapshotStateMachine{}
	g, err := StartGroup(context.Background(), GroupOptions{
		ID: "automatic-snapshot", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1,
		StateMachine: sm, Transport: transport, Storage: store, ElectionTick: 5, HeartbeatTick: 1,
		SnapshotPolicy: SnapshotPolicy{SnapshotEntries: 3, SnapshotInterval: time.Hour, MinRetainEntries: 1},
	})
	if err != nil {
		t.Fatalf("StartGroup() error = %v", err)
	}
	transport.register(g)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := g.Campaign(ctx); err != nil {
		t.Fatalf("Campaign() error = %v", err)
	}
	if err := WaitUntil(ctx, 10*time.Millisecond, func() bool { g.Tick(); return g.Leader() == 1 }); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	for i := 0; i < 4; i++ {
		cmd := NewCommand(CommandScopeSystem, wal.RecordType("test.count"), []byte(`{}`), fmt.Sprintf("automatic-count-%d", i))
		if _, err := g.Propose(ctx, cmd); err != nil {
			g.Stop()
			t.Fatalf("Propose(%d) error = %v", i, err)
		}
	}
	if err := WaitUntil(ctx, 10*time.Millisecond, func() bool {
		_, snapshotIndex := g.StorageProgress()
		return snapshotIndex > 0
	}); err != nil {
		g.Stop()
		t.Fatalf("automatic snapshot was not created: %v", err)
	}
	lastIndex, snapshotIndex := g.StorageProgress()
	firstIndex, err := store.FirstIndex()
	if err != nil {
		g.Stop()
		t.Fatalf("FirstIndex() error = %v", err)
	}
	if snapshotIndex == 0 || lastIndex < snapshotIndex || firstIndex != snapshotIndex {
		g.Stop()
		t.Fatalf("unexpected automatic snapshot/retained-tail progress: first=%d snapshot=%d last=%d, want first==snapshot for one retained entry", firstIndex, snapshotIndex, lastIndex)
	}
	firstSnapshotIndex := snapshotIndex
	for i := 4; i < 8; i++ {
		cmd := NewCommand(CommandScopeSystem, wal.RecordType("test.count"), []byte(`{}`), fmt.Sprintf("automatic-count-%d", i))
		if _, err := g.Propose(ctx, cmd); err != nil {
			g.Stop()
			t.Fatalf("Propose(%d) after first automatic snapshot error = %v", i, err)
		}
	}
	if err := WaitUntil(ctx, 10*time.Millisecond, func() bool {
		_, nextSnapshotIndex := g.StorageProgress()
		return nextSnapshotIndex > firstSnapshotIndex
	}); err != nil {
		g.Stop()
		t.Fatalf("second automatic snapshot was not created after post-snapshot writes: %v", err)
	}
	g.Stop()

	reopened, err := NewPersistentStorage(store.dir)
	if err != nil {
		t.Fatalf("reopen NewPersistentStorage() error = %v", err)
	}
	restored := &countingSnapshotStateMachine{}
	g2, err := StartGroup(context.Background(), GroupOptions{ID: "automatic-snapshot", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: restored, Transport: transport, Storage: reopened, ReplayCommittedEntries: true, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("restart StartGroup() error = %v", err)
	}
	defer g2.Stop()
	if restored.Count() != 8 {
		t.Fatalf("restored count=%d want 8; repeated snapshot replay or retained tail was lost", restored.Count())
	}
}

func TestPersistentRaftGroupEmptyStorageRejoinInstallsSnapshotAndTail(t *testing.T) {
	transport := newMemoryTransport()
	ctx := context.Background()
	peers := []NodeID{1, 2, 3}
	dirs := map[NodeID]string{}
	groups := map[NodeID]*Group{}
	sms := map[NodeID]*countingSnapshotStateMachine{}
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
		sm := &countingSnapshotStateMachine{}
		g, err := StartGroup(ctx, GroupOptions{ID: "snapshot-rejoin", NodeID: id, Peers: peers, PartitionCount: 64, StateMachine: sm, Transport: transport, Storage: store, ReplayCommittedEntries: true, ElectionTick: 5, HeartbeatTick: 1})
		if err != nil {
			t.Fatalf("StartGroup(%d) error = %v", id, err)
		}
		groups[id] = g
		sms[id] = sm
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
	waitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	waitLeader := func() *Group {
		t.Helper()
		var out *Group
		if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool { out = leader(); return out != nil }); err != nil {
			t.Fatalf("leader election timed out: %v", err)
		}
		return out
	}
	proposeCount := func(prefix string, count int) {
		t.Helper()
		for i := 0; i < count; i++ {
			cmd := NewCommand(CommandScopeSystem, wal.RecordType("system.test"), []byte(`{"ok":true}`), prefix+"-"+string(rune('0'+i)))
			if _, err := waitLeader().Propose(waitCtx, cmd); err != nil {
				t.Fatalf("Propose(%s %d) error = %v", prefix, i, err)
			}
		}
	}
	safeCount := func(id NodeID) int {
		if sm := sms[id]; sm != nil {
			return sm.Count()
		}
		return -1
	}
	waitCounts := func(ids []NodeID, want int, label string) {
		t.Helper()
		if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool {
			for _, id := range ids {
				if safeCount(id) < want {
					return false
				}
			}
			return true
		}); err != nil {
			t.Fatalf("%s counts did not reach %d: node1=%d node2=%d node3=%d err=%v", label, want, safeCount(1), safeCount(2), safeCount(3), err)
		}
	}

	proposeCount("before-wipe", 3)
	waitCounts(peers, 3, "initial")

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

	activeIDs := []NodeID{1, 2}
	proposeCount("snapshotted-while-wiped", 5)
	waitCounts(activeIDs, 8, "pre-snapshot active quorum")
	var snapshotIndex uint64
	groupsMu.RLock()
	for _, id := range activeIDs {
		idx, err := groups[id].CreateSnapshot(0, true)
		if err != nil {
			groupsMu.RUnlock()
			t.Fatalf("CreateSnapshot(%d) error = %v", id, err)
		}
		if idx > snapshotIndex {
			snapshotIndex = idx
		}
	}
	groupsMu.RUnlock()
	if snapshotIndex == 0 {
		t.Fatal("expected non-zero active quorum snapshot index")
	}

	proposeCount("tail-while-wiped", 2)
	waitCounts(activeIDs, 10, "tail active quorum")

	store, err := NewPersistentStorage(dirs[wipedID])
	if err != nil {
		t.Fatalf("rejoin NewPersistentStorage() error = %v", err)
	}
	rejoinedSM := &countingSnapshotStateMachine{}
	rejoined, err := StartGroup(ctx, GroupOptions{ID: "snapshot-rejoin", NodeID: wipedID, Peers: peers, PartitionCount: 64, StateMachine: rejoinedSM, Transport: transport, Storage: store, ReplayCommittedEntries: true, JoinExisting: true, ElectionTick: 5, HeartbeatTick: 1})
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

	proposeCount("after-rejoin", 1)
	if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool { return rejoinedSM.Count() >= 11 }); err != nil {
		term, commit, applied := rejoined.Progress()
		last, snap := rejoined.StorageProgress()
		t.Fatalf("wiped same-ID rejoin did not restore snapshot plus tail: count=%d term=%d commit=%d applied=%d last=%d snapshot=%d want_snapshot>=%d err=%v", rejoinedSM.Count(), term, commit, applied, last, snap, snapshotIndex, err)
	}
	_, installedSnapshot := rejoined.StorageProgress()
	if installedSnapshot < snapshotIndex {
		t.Fatalf("rejoined snapshot index=%d want at least active quorum snapshot index=%d", installedSnapshot, snapshotIndex)
	}
}

func TestPersistentRaftGroupEmptyStorageRejoinReportsSnapshotForIdleGroup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transport := newMemoryTransport()
	peers := []NodeID{1, 2, 3}
	dirs := map[NodeID]string{}
	groups := map[NodeID]*Group{}
	var groupsMu sync.RWMutex
	for _, id := range peers {
		dirs[id] = t.TempDir()
		store, err := NewPersistentStorage(dirs[id])
		if err != nil {
			t.Fatalf("NewPersistentStorage(%d) error = %v", id, err)
		}
		g, err := StartGroup(ctx, GroupOptions{ID: "snapshot-rejoin-idle", NodeID: id, Peers: peers, PartitionCount: 64, StateMachine: &countingSnapshotStateMachine{}, Transport: transport, Storage: store, ReplayCommittedEntries: true, ElectionTick: 5, HeartbeatTick: 1})
		if err != nil {
			t.Fatalf("StartGroup(%d) error = %v", id, err)
		}
		groups[id] = g
		transport.register(g)
	}
	defer func() {
		groupsMu.RLock()
		defer groupsMu.RUnlock()
		for _, g := range groups {
			g.Stop()
		}
	}()
	stopTick := make(chan struct{})
	defer close(stopTick)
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
	waitCtx, cancelWait := context.WithTimeout(ctx, 10*time.Second)
	defer cancelWait()
	if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool {
		leaders := map[NodeID]int{}
		groupsMu.RLock()
		defer groupsMu.RUnlock()
		for _, g := range groups {
			if l := g.Leader(); l != 0 {
				leaders[l]++
			}
		}
		for _, count := range leaders {
			if count >= 2 {
				return true
			}
		}
		return false
	}); err != nil {
		t.Fatalf("leader election timed out: %v", err)
	}
	if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool {
		groupsMu.RLock()
		defer groupsMu.RUnlock()
		for _, id := range []NodeID{1, 2} {
			last, _ := groups[id].StorageProgress()
			if last < 3 {
				return false
			}
		}
		return true
	}); err != nil {
		t.Fatalf("active idle groups did not apply bootstrap entries: %v", err)
	}

	wipedID := NodeID(3)
	transport.unregister(wipedID)
	groupsMu.Lock()
	groups[wipedID].Stop()
	delete(groups, wipedID)
	groupsMu.Unlock()
	if err := os.RemoveAll(dirs[wipedID]); err != nil {
		t.Fatalf("RemoveAll(wiped dir) error = %v", err)
	}
	if err := os.MkdirAll(dirs[wipedID], 0o755); err != nil {
		t.Fatalf("MkdirAll(wiped dir) error = %v", err)
	}

	var snapshotIndex uint64
	groupsMu.RLock()
	for _, id := range []NodeID{1, 2} {
		idx, err := groups[id].CreateSnapshot(0, true)
		if err != nil {
			groupsMu.RUnlock()
			t.Fatalf("CreateSnapshot(%d) error = %v", id, err)
		}
		if idx > snapshotIndex {
			snapshotIndex = idx
		}
	}
	groupsMu.RUnlock()
	if snapshotIndex == 0 {
		t.Fatal("expected non-zero active quorum snapshot index")
	}

	store, err := NewPersistentStorage(dirs[wipedID])
	if err != nil {
		t.Fatalf("rejoin NewPersistentStorage() error = %v", err)
	}
	rejoined, err := StartGroup(ctx, GroupOptions{ID: "snapshot-rejoin-idle", NodeID: wipedID, Peers: peers, PartitionCount: 64, StateMachine: &countingSnapshotStateMachine{}, Transport: transport, Storage: store, ReplayCommittedEntries: true, JoinExisting: true, ElectionTick: 5, HeartbeatTick: 1})
	if err != nil {
		t.Fatalf("rejoin StartGroup() error = %v", err)
	}
	groupsMu.Lock()
	groups[wipedID] = rejoined
	groupsMu.Unlock()
	transport.mu.Lock()
	delete(transport.drop, wipedID)
	transport.mu.Unlock()
	transport.register(rejoined)

	if err := WaitUntil(waitCtx, 20*time.Millisecond, func() bool {
		_, installedSnapshot := rejoined.StorageProgress()
		return installedSnapshot != 0
	}); err != nil {
		term, commit, applied := rejoined.Progress()
		last, snap := rejoined.StorageProgress()
		t.Fatalf("idle wiped same-ID rejoin did not report snapshot progress: term=%d commit=%d applied=%d last=%d snapshot=%d active_snapshot=%d err=%v", term, commit, applied, last, snap, snapshotIndex, err)
	}
}

func TestStartGroupRejectsNonEmptySnapshotForApplyOnlyStateMachine(t *testing.T) {
	store, err := NewPersistentStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewPersistentStorage() error = %v", err)
	}
	if err := store.ApplySnapshot(raftpb.Snapshot{Data: []byte("application-state"), Metadata: raftpb.SnapshotMetadata{Index: 1, Term: 1, ConfState: raftpb.ConfState{Voters: []uint64{1}}}}); err != nil {
		t.Fatalf("ApplySnapshot() error = %v", err)
	}
	_, err = StartGroup(context.Background(), GroupOptions{ID: "snapshot-restore", NodeID: 1, Peers: []NodeID{1}, PartitionCount: 1, StateMachine: &MemoryStateMachine{}, Transport: newMemoryTransport(), Storage: store, ReplayCommittedEntries: true})
	if err == nil || !strings.Contains(err.Error(), "cannot restore non-empty raft snapshot") {
		t.Fatalf("StartGroup() error = %v, want non-empty snapshot restore failure", err)
	}
}
