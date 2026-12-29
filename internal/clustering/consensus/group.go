package consensus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.etcd.io/raft/v3"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

type GroupID string
type NodeID uint64

var ErrNoLeader = errors.New("raft group has no leader")
var ErrNotLeader = errors.New("raft group local node is not leader")
var ErrReadBarrierShutdown = errors.New("raft read barriers are closed for daemon shutdown")

type FatalApplyError struct{ Err error }

func (e *FatalApplyError) Error() string { return "fatal raft state-machine apply: " + e.Err.Error() }
func (e *FatalApplyError) Unwrap() error { return e.Err }

func NewFatalApplyError(err error) error {
	if err == nil {
		return nil
	}
	if IsFatalApplyError(err) {
		return err
	}
	return &FatalApplyError{Err: err}
}

func IsFatalApplyError(err error) bool {
	var target *FatalApplyError
	return errors.As(err, &target)
}

// CommandRejectionError marks a deterministic command-level rejection. A
// rejected command is still a committed Raft entry: replicas may advance past
// it after recording the rejection result, while infrastructure and
// state-machine failures must stop application and remain replayable.
type CommandRejectionError struct{ Err error }

func (e *CommandRejectionError) Error() string { return e.Err.Error() }
func (e *CommandRejectionError) Unwrap() error { return e.Err }

func NewCommandRejection(err error) error {
	if err == nil {
		return nil
	}
	if IsCommandRejection(err) {
		return err
	}
	return &CommandRejectionError{Err: err}
}

func IsCommandRejection(err error) bool {
	var target *CommandRejectionError
	return errors.As(err, &target)
}

const slowRaftReadApplyWait = 100 * time.Millisecond

type ProposalResult struct {
	Index  uint64
	Term   uint64
	Timing ProposalTiming
}

// ProposalTiming breaks down the local leader-side lifecycle of one Raft
// proposal. Durations are best-effort diagnostics: append/send timings may be
// shared across all commands in one raft.Ready batch.
type ProposalTiming struct {
	Validate          time.Duration
	Encode            time.Duration
	WaiterRegister    time.Duration
	NodePropose       time.Duration
	WaitApply         time.Duration
	StorageAppend     time.Duration
	MessageSend       time.Duration
	StateMachineApply time.Duration
	ReadyEntries      int
	ReadyMessages     int
}

type ReadBarrierResult struct {
	Index uint64
	Term  uint64
}

type ReadDiagnostics struct {
	ReadIndexAttempts       uint64
	ReadIndexSuccesses      uint64
	ReadIndexFailures       uint64
	ReadIndexTimeouts       uint64
	ReadIndexNoLeader       uint64
	ReadIndexNotLeader      uint64
	ApplyWaitFailures       uint64
	LastFailureAt           time.Time
	LastFailureReason       string
	LastReadIndex           uint64
	LastAppliedWaitIndex    uint64
	LastAppliedWaitSuccess  uint64
	LastAppliedWaitDuration time.Duration
}

type Group struct {
	id             GroupID
	nodeID         NodeID
	partitionCount uint32
	peers          []NodeID
	node           raft.Node
	storage        raftStorage
	transport      Transport
	sm             StateMachine

	ctx                 context.Context
	cancel              context.CancelFunc
	done                chan struct{}
	snapshotDone        chan struct{}
	readBarrierShutdown <-chan struct{}

	mu                             sync.Mutex
	backupMu                       sync.RWMutex
	leader                         NodeID
	term                           uint64
	commitIndex                    uint64
	appliedIndex                   uint64
	waiters                        map[string]chan proposalOutcome
	readSeq                        uint64
	readinessGeneration            uint64
	restoringSnapshot              bool
	readWaiters                    map[string]chan readIndexOutcome
	readDiagnostics                ReadDiagnostics
	applyFailure                   error
	proposalTimings                map[string]*ProposalTiming
	joinExisting                   bool
	snapshotPolicy                 SnapshotPolicy
	pendingSnapshotCompactionIndex uint64
	catchupRecoveryOnce            sync.Once
	idleJoinSnapshotOnce           sync.Once
}

type proposalOutcome struct {
	result ProposalResult
	err    error
}

type readIndexOutcome struct {
	result ReadBarrierResult
	err    error
}

type Transport interface {
	Send(ctx context.Context, groupID GroupID, from NodeID, messages []raftpb.Message)
}

type GroupOptions struct {
	ID             GroupID
	NodeID         NodeID
	Peers          []NodeID
	PartitionCount uint32
	StateMachine   StateMachine
	Transport      Transport
	ElectionTick   int
	HeartbeatTick  int

	// Storage optionally supplies durable raft storage. When nil, StartGroup uses
	// in-memory storage for tests and non-durable experimental groups.
	Storage raftStorage

	// ReplayCommittedEntries rebuilds a volatile state machine by restoring any
	// persisted raft snapshot first, then replaying committed entries from Storage
	// before raft restarts. Enable this only for state machines whose snapshot
	// restore and ApplyCommand paths are safe to run into a fresh instance.
	ReplayCommittedEntries bool

	// JoinExisting marks an empty-storage node as a member rejoining an already
	// bootstrapped raft group. Same-ID data loss can leave the leader's volatile
	// progress for this peer ahead of the re-created local log; rejoin mode enables
	// bounded catch-up nudges when that condition is observed.
	JoinExisting bool

	// SnapshotPolicy enables bounded automatic snapshot and log compaction for
	// state machines with complete snapshot/restore support. A zero policy is off.
	SnapshotPolicy SnapshotPolicy

	// Shared by groups in a MultiGroup. Nil leaves read barriers open for
	// the lifetime of this group.
	readBarrierShutdown <-chan struct{}
}

type SnapshotPolicy struct {
	SnapshotEntries  uint64
	SnapshotInterval time.Duration
	MaxLogBytes      int64
	MinRetainEntries uint64
}

func (p SnapshotPolicy) enabled() bool {
	return p.SnapshotEntries > 0 || p.SnapshotInterval > 0 || p.MaxLogBytes > 0
}

func StartGroup(ctx context.Context, opts GroupOptions) (*Group, error) {
	if opts.ID == "" || opts.NodeID == 0 || len(opts.Peers) == 0 || opts.StateMachine == nil || opts.Transport == nil {
		return nil, fmt.Errorf("group id, node id, peers, state machine, and transport are required")
	}
	if opts.SnapshotPolicy.enabled() {
		if opts.SnapshotPolicy.MinRetainEntries > 0 && opts.SnapshotPolicy.SnapshotEntries > 0 && opts.SnapshotPolicy.MinRetainEntries >= opts.SnapshotPolicy.SnapshotEntries {
			return nil, fmt.Errorf("raft snapshot minimum retained entries must be lower than the snapshot entry threshold")
		}
		if _, ok := opts.StateMachine.(StateMachineSnapshotter); !ok {
			return nil, fmt.Errorf("raft group %s automatic snapshots require a snapshot-capable state machine", opts.ID)
		}
		if _, ok := opts.StateMachine.(StateMachineSnapshotRestorer); !ok {
			return nil, fmt.Errorf("raft group %s automatic snapshots require a snapshot-restorable state machine", opts.ID)
		}
		if validator, ok := opts.StateMachine.(StateMachineSnapshotValidator); ok {
			if err := validator.ValidateSnapshotContract(); err != nil {
				return nil, fmt.Errorf("raft group %s automatic snapshot contract is incomplete: %w", opts.ID, err)
			}
		}
	}
	storage := opts.Storage
	if storage == nil {
		storage = raft.NewMemoryStorage()
	}
	if opts.SnapshotPolicy.MaxLogBytes > 0 && opts.SnapshotPolicy.SnapshotEntries == 0 && opts.SnapshotPolicy.SnapshotInterval == 0 {
		if _, ok := storage.(interface{ RetainedLogBytes() (int64, error) }); !ok {
			return nil, fmt.Errorf("raft group %s snapshot max-log-bytes trigger requires persistent storage or another snapshot trigger", opts.ID)
		}
	}
	initialSnapshotIndex := uint64(0)
	if opts.SnapshotPolicy.enabled() {
		snapshot, err := storage.Snapshot()
		if err != nil && !errors.Is(err, raft.ErrSnapshotTemporarilyUnavailable) {
			return nil, fmt.Errorf("read initial snapshot for automatic compaction: %w", err)
		}
		initialSnapshotIndex = snapshot.Metadata.Index
	}
	initialAppliedIndex := uint64(0)
	if opts.ReplayCommittedEntries {
		applied, err := restoreSnapshotAndReplayCommittedEntries(ctx, storage, opts.StateMachine, opts.PartitionCount)
		if err != nil {
			return nil, fmt.Errorf("restore raft snapshot and replay committed entries: %w", err)
		}
		initialAppliedIndex = applied
	}
	hs, _, err := storage.InitialState()
	if err != nil {
		return nil, fmt.Errorf("read initial raft state: %w", err)
	}
	peers := make([]raft.Peer, 0, len(opts.Peers))
	for _, peer := range opts.Peers {
		if peer == 0 {
			return nil, fmt.Errorf("peer node id must be positive")
		}
		peers = append(peers, raft.Peer{ID: uint64(peer)})
	}
	electionTick := opts.ElectionTick
	if electionTick == 0 {
		electionTick = 10
	}
	heartbeatTick := opts.HeartbeatTick
	if heartbeatTick == 0 {
		heartbeatTick = 1
	}
	cfg := &raft.Config{ID: uint64(opts.NodeID), ElectionTick: electionTick, HeartbeatTick: heartbeatTick, Storage: storage, Applied: initialAppliedIndex, MaxSizePerMsg: 1024 * 1024, MaxInflightMsgs: 256}
	ctx, cancel := context.WithCancel(ctx)
	hasState := hasPersistentRaftState(storage)
	var node raft.Node
	if hasState {
		node = raft.RestartNode(cfg)
	} else {
		node = raft.StartNode(cfg, peers)
	}
	g := &Group{id: opts.ID, nodeID: opts.NodeID, partitionCount: opts.PartitionCount, peers: append([]NodeID(nil), opts.Peers...), node: node, storage: storage, transport: opts.Transport, sm: opts.StateMachine, ctx: ctx, cancel: cancel, done: make(chan struct{}), readBarrierShutdown: opts.readBarrierShutdown, term: hs.Term, commitIndex: hs.Commit, appliedIndex: initialAppliedIndex, waiters: map[string]chan proposalOutcome{}, readWaiters: map[string]chan readIndexOutcome{}, proposalTimings: map[string]*ProposalTiming{}, joinExisting: opts.JoinExisting, snapshotPolicy: opts.SnapshotPolicy, pendingSnapshotCompactionIndex: initialSnapshotIndex}
	go g.run()
	if opts.SnapshotPolicy.enabled() {
		g.snapshotDone = make(chan struct{})
		go func() {
			defer close(g.snapshotDone)
			g.runAutomaticSnapshots()
		}()
	}
	return g, nil
}

func hasPersistentRaftState(storage raftStorage) bool {
	hs, _, err := storage.InitialState()
	if err == nil && !raft.IsEmptyHardState(hs) {
		return true
	}
	last, err := storage.LastIndex()
	return err == nil && last > 0
}

func restoreSnapshotAndReplayCommittedEntries(ctx context.Context, storage raftStorage, sm StateMachine, partitionCount uint32) (uint64, error) {
	hs, _, err := storage.InitialState()
	if err != nil {
		return 0, err
	}
	applied := uint64(0)
	if snap, err := storage.Snapshot(); err == nil && !raft.IsEmptySnap(snap) {
		if err := restoreStateMachineSnapshot(sm, snap); err != nil {
			return 0, err
		}
		applied = snap.Metadata.Index
	} else if err != nil && !errors.Is(err, raft.ErrSnapshotTemporarilyUnavailable) {
		return 0, err
	}
	if hs.Commit == 0 {
		return applied, nil
	}
	first, err := storage.FirstIndex()
	if err != nil {
		return applied, err
	}
	if applied > 0 && first <= applied {
		first = applied + 1
	}
	last, err := storage.LastIndex()
	if err != nil {
		return applied, err
	}
	commit := hs.Commit
	if commit > last {
		commit = last
	}
	if commit < first {
		return applied, nil
	}
	entries, err := storage.Entries(first, commit+1, ^uint64(0))
	if err != nil {
		return applied, err
	}
	for _, entry := range entries {
		if entry.Type == raftpb.EntryNormal && len(entry.Data) > 0 {
			cmd, err := DecodeCommand(entry.Data)
			if err != nil {
				return applied, err
			}
			if err := cmd.Validate(partitionCount); err != nil {
				return applied, err
			}
			if err := sm.ApplyCommand(ctx, ApplyContext{RaftIndex: entry.Index, RaftTerm: entry.Term, Replay: true}, cmd); err != nil && !IsCommandRejection(err) {
				return applied, NewFatalApplyError(err)
			}
		}
		if entry.Index > applied {
			applied = entry.Index
		}
	}
	if commit > applied {
		applied = commit
	}
	return applied, nil
}

func restoreStateMachineSnapshot(sm StateMachine, snap raftpb.Snapshot) error {
	if raft.IsEmptySnap(snap) || len(snap.Data) == 0 {
		return nil
	}
	restorer, ok := sm.(StateMachineSnapshotRestorer)
	if !ok {
		return fmt.Errorf("state machine cannot restore non-empty raft snapshot at index %d", snap.Metadata.Index)
	}
	if err := restorer.RestoreSnapshot(snap.Data); err != nil {
		return fmt.Errorf("restore state machine snapshot at index %d: %w", snap.Metadata.Index, err)
	}
	return nil
}

func emptyConfState(cs raftpb.ConfState) bool {
	return len(cs.Voters) == 0 && len(cs.Learners) == 0 && len(cs.VotersOutgoing) == 0 && len(cs.LearnersNext) == 0 && !cs.AutoLeave
}

func (g *Group) Stop() {
	g.cancel()
	<-g.done
	if g.snapshotDone != nil {
		<-g.snapshotDone
	}
}

func (g *Group) Tick() { g.node.Tick() }

func (g *Group) Step(ctx context.Context, msg raftpb.Message) error {
	if err := g.ApplyFailure(); err != nil {
		return err
	}
	if g.storage != nil {
		last, err := g.storage.LastIndex()
		if err == nil {
			if msg.Type == raftpb.MsgHeartbeat && msg.Commit > 0 {
				if msg.Commit > last {
					originalCommit := msg.Commit
					msg.Commit = last
					g.nudgeLeaderToProbeFollower(ctx, msg, originalCommit, last)
					g.triggerIdleJoinSnapshot(originalCommit, last)
					g.triggerCatchupRecovery(originalCommit)
				} else {
					g.triggerIdleJoinSnapshot(msg.Commit, last)
				}
			}
		}
	}
	return g.node.Step(ctx, msg)
}

func (g *Group) triggerIdleJoinSnapshot(leaderCommit uint64, localLast uint64) {
	if g == nil || !g.joinExisting || leaderCommit == 0 || localLast == 0 {
		return
	}
	// A freshly wiped same-ID member bootstraps the static voter config locally.
	// For idle groups, an operator-forced snapshot on the active quorum advances
	// the leader commit by exactly the snapshot/no-op entry beyond that local
	// bootstrap tail. There may be no later proposal to force snapshot transfer,
	// so publish a compacted local snapshot once the bootstrap entries are applied.
	// Do not do this for data-bearing gaps; those must install the leader snapshot.
	if leaderCommit > localLast+1 {
		return
	}
	target := localLast
	if leaderCommit < target {
		target = leaderCommit
	}
	g.idleJoinSnapshotOnce.Do(func() {
		go func(target uint64) {
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			ticker := time.NewTicker(100 * time.Millisecond)
			defer ticker.Stop()
			for {
				last, snapshotIndex := g.StorageProgress()
				_, _, applied := g.Progress()
				if snapshotIndex != 0 {
					return
				}
				if last >= target && applied >= target {
					_, _ = g.CreateSnapshot(target, true)
					return
				}
				select {
				case <-g.ctx.Done():
					return
				case <-deadline.C:
					return
				case <-ticker.C:
				}
			}
		}(target)
	})
}

func (g *Group) triggerCatchupRecovery(targetIndex uint64) {
	if g == nil || !g.joinExisting || targetIndex == 0 {
		return
	}
	// Raft leaders may keep volatile Progress.Match from before this same-ID
	// member lost storage. Rejected appends cannot reduce Match, so force a
	// bounded election cycle after startup/config entries settle; the new leader
	// rebuilds follower progress from zero and can probe/catch this member up.
	g.catchupRecoveryOnce.Do(func() {
		go func() {
			staleTimer := time.NewTimer(2 * time.Second)
			defer staleTimer.Stop()
			select {
			case <-g.ctx.Done():
				return
			case <-staleTimer.C:
			}
			ticker := time.NewTicker(500 * time.Millisecond)
			defer ticker.Stop()
			for attempts := 0; attempts < 8; attempts++ {
				if g.storage != nil {
					last, err := g.storage.LastIndex()
					if err == nil && last >= targetIndex {
						return
					}
				}
				_ = g.node.Campaign(g.ctx)
				select {
				case <-g.ctx.Done():
					return
				case <-ticker.C:
				}
			}
		}()
	})
}

func (g *Group) nudgeLeaderToProbeFollower(ctx context.Context, heartbeat raftpb.Message, leaderCommit uint64, localLast uint64) {
	if g == nil || g.transport == nil || heartbeat.From == 0 {
		return
	}
	term := uint64(0)
	if g.storage != nil && localLast > 0 {
		if t, err := g.storage.Term(localLast); err == nil {
			term = t
		}
	}
	g.transport.Send(ctx, g.id, g.nodeID, []raftpb.Message{{Type: raftpb.MsgAppResp, From: uint64(g.nodeID), To: heartbeat.From, Term: heartbeat.Term, Index: leaderCommit, Reject: true, RejectHint: localLast, LogTerm: term}})
}

func (g *Group) Leader() NodeID {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.leader
}

// ApplyFailure reports the terminal local failure that stopped this group's
// apply loop. A failed group intentionally reports no leader until it is
// restarted from durable Raft state and the committed entry can be replayed.
func (g *Group) ApplyFailure() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.applyFailure
}

func (g *Group) Progress() (term uint64, commitIndex uint64, appliedIndex uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.term, g.commitIndex, g.appliedIndex
}

type BackupCheckpoint struct {
	GroupID       GroupID
	NodeID        NodeID
	Leader        NodeID
	Term          uint64
	BarrierIndex  uint64
	CommitIndex   uint64
	AppliedIndex  uint64
	LastIndex     uint64
	SnapshotIndex uint64
	FrozenAt      time.Time
}

type BackupFreezeLease struct {
	Checkpoint BackupCheckpoint
	release    func()
	once       sync.Once
}

func (l *BackupFreezeLease) Release() {
	if l == nil {
		return
	}
	l.once.Do(func() {
		if l.release != nil {
			l.release()
		}
	})
}

func (g *Group) AcquireBackupFreeze(ctx context.Context, barrier uint64) (*BackupFreezeLease, error) {
	if g == nil || g.storage == nil {
		return nil, fmt.Errorf("raft group and storage are required")
	}
	if err := g.WaitApplied(ctx, barrier); err != nil {
		return nil, err
	}
	locked := make(chan struct{})
	go func() {
		g.backupMu.Lock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-ctx.Done():
		go func() {
			<-locked
			g.backupMu.Unlock()
		}()
		return nil, ctx.Err()
	}
	if flusher, ok := g.storage.(interface{ Flush() error }); ok {
		if err := flusher.Flush(); err != nil {
			g.backupMu.Unlock()
			return nil, err
		}
	}
	term, commit, applied := g.Progress()
	last, snap := g.StorageProgress()
	if applied < barrier {
		g.backupMu.Unlock()
		return nil, fmt.Errorf("raft group %s applied index %d is behind backup barrier %d", g.id, applied, barrier)
	}
	lease := &BackupFreezeLease{Checkpoint: BackupCheckpoint{GroupID: g.id, NodeID: g.nodeID, Leader: g.Leader(), Term: term, BarrierIndex: barrier, CommitIndex: commit, AppliedIndex: applied, LastIndex: last, SnapshotIndex: snap, FrozenAt: time.Now().UTC()}}
	lease.release = g.backupMu.Unlock
	return lease, nil
}

func (g *Group) StorageProgress() (lastIndex uint64, snapshotIndex uint64) {
	if g == nil || g.storage == nil {
		return 0, 0
	}
	if last, err := g.storage.LastIndex(); err == nil {
		lastIndex = last
	}
	if snap, err := g.storage.Snapshot(); err == nil {
		snapshotIndex = snap.Metadata.Index
	}
	return lastIndex, snapshotIndex
}

func (g *Group) CreateSnapshot(index uint64, compact bool) (uint64, error) {
	return g.createSnapshot(index, compact, 0)
}

func (g *Group) createSnapshot(index uint64, compact bool, minRetainEntries uint64) (uint64, error) {
	if g == nil || g.storage == nil || g.sm == nil {
		return 0, fmt.Errorf("raft group, storage, and state machine are required")
	}
	// Keep the selected applied index, state-machine bytes, Raft snapshot, and
	// optional compaction on one apply-free boundary. processReady holds the read
	// side while applying entries and installed snapshots.
	g.backupMu.Lock()
	defer g.backupMu.Unlock()
	snapshotter, ok := g.sm.(StateMachineSnapshotter)
	if !ok {
		return 0, fmt.Errorf("state machine cannot create raft snapshots")
	}
	g.mu.Lock()
	applied := g.appliedIndex
	g.mu.Unlock()
	if index == 0 {
		index = applied
	}
	if index == 0 {
		return 0, fmt.Errorf("cannot snapshot before any applied entries")
	}
	if index != applied {
		return 0, fmt.Errorf("cannot snapshot index %d with current state applied at index %d", index, applied)
	}
	data, err := snapshotter.Snapshot()
	if err != nil {
		return 0, fmt.Errorf("create state machine snapshot: %w", err)
	}
	_, cs, err := g.storage.InitialState()
	if err != nil {
		return 0, err
	}
	if emptyConfState(cs) {
		cs.Voters = make([]uint64, 0, len(g.peers))
		for _, peer := range g.peers {
			cs.Voters = append(cs.Voters, uint64(peer))
		}
	}
	snap, err := g.storage.CreateSnapshot(index, &cs, data)
	if err != nil {
		return 0, err
	}
	if compact {
		compactIndex := index
		if minRetainEntries > 0 {
			if index <= minRetainEntries {
				compactIndex = 0
			} else {
				compactIndex = index - minRetainEntries
			}
		}
		if compactIndex > 0 {
			firstIndex, err := g.storage.FirstIndex()
			if err != nil {
				return 0, err
			}
			if compactIndex >= firstIndex {
				if err := g.storage.Compact(compactIndex); err != nil {
					return snap.Metadata.Index, fmt.Errorf("compact raft log through index %d after durable snapshot: %w", compactIndex, err)
				}
			}
		}
	}
	return snap.Metadata.Index, nil
}

func (g *Group) compactThroughSnapshot(snapshotTarget, minRetainEntries uint64) error {
	if g == nil || g.storage == nil {
		return fmt.Errorf("raft group and storage are required")
	}
	g.backupMu.Lock()
	defer g.backupMu.Unlock()
	snapshot, err := g.storage.Snapshot()
	if err != nil {
		return err
	}
	index := snapshot.Metadata.Index
	if index < snapshotTarget {
		return fmt.Errorf("durable snapshot index %d is below pending compaction index %d", index, snapshotTarget)
	}
	if index == 0 || index <= minRetainEntries {
		return nil
	}
	compactIndex := index - minRetainEntries
	firstIndex, err := g.storage.FirstIndex()
	if err != nil {
		return err
	}
	if compactIndex < firstIndex {
		if err := g.storage.Compact(compactIndex); errors.Is(err, raft.ErrCompacted) {
			return nil
		} else {
			return err
		}
	}
	lastIndex, err := g.storage.LastIndex()
	if err != nil {
		return err
	}
	if compactIndex > lastIndex {
		return fmt.Errorf("snapshot compaction index %d exceeds last raft index %d", compactIndex, lastIndex)
	}
	return g.storage.Compact(compactIndex)
}

func (g *Group) runAutomaticSnapshots() {
	const checkInterval = time.Second
	ticker := time.NewTicker(checkInterval)
	defer ticker.Stop()
	lastSnapshotAt := time.Now()
	retryAfter := time.Time{}
	for {
		select {
		case <-g.ctx.Done():
			return
		case <-ticker.C:
		}
		if time.Now().Before(retryAfter) {
			continue
		}
		lastIndex, snapshotIndex := g.StorageProgress()
		policy := g.snapshotPolicy
		if g.pendingSnapshotCompactionIndex > 0 {
			if err := g.compactThroughSnapshot(g.pendingSnapshotCompactionIndex, policy.MinRetainEntries); err != nil {
				slog.Default().Warn("raft automatic snapshot compaction failed; will retry", "group_id", string(g.id), "node_id", uint64(g.nodeID), "snapshot_index", g.pendingSnapshotCompactionIndex, "error", err)
				retryAfter = time.Now().Add(30 * time.Second)
				continue
			}
			g.pendingSnapshotCompactionIndex = 0
			lastSnapshotAt = time.Now()
		}
		_, commitIndex, appliedIndex := g.Progress()
		if appliedIndex == 0 || appliedIndex <= snapshotIndex || appliedIndex > commitIndex || lastIndex < appliedIndex {
			continue
		}
		entriesSinceSnapshot := appliedIndex - snapshotIndex
		due := policy.SnapshotEntries > 0 && entriesSinceSnapshot >= policy.SnapshotEntries
		if policy.MaxLogBytes > 0 {
			if retainedLogSize, ok := g.storage.(interface{ RetainedLogBytes() (int64, error) }); ok {
				logBytes, err := retainedLogSize.RetainedLogBytes()
				if err != nil {
					slog.Default().Warn("raft automatic snapshot log-size check failed", "group_id", string(g.id), "node_id", uint64(g.nodeID), "error", err)
					retryAfter = time.Now().Add(30 * time.Second)
					continue
				}
				due = due || logBytes >= policy.MaxLogBytes
			}
		}
		if policy.SnapshotInterval > 0 && time.Since(lastSnapshotAt) >= policy.SnapshotInterval {
			due = true
		}
		if !due {
			continue
		}
		index := appliedIndex
		// Select the latest applied index after createSnapshot has acquired the
		// apply freeze; the sampled index can become stale while waiting for it.
		snapshotIndex, err := g.createSnapshot(0, true, policy.MinRetainEntries)
		if err != nil {
			if snapshotIndex > 0 {
				g.pendingSnapshotCompactionIndex = snapshotIndex
			}
			slog.Default().Warn("raft automatic snapshot failed; will retry", "group_id", string(g.id), "node_id", uint64(g.nodeID), "index", index, "error", err)
			retryAfter = time.Now().Add(30 * time.Second)
			continue
		}
		lastSnapshotAt = time.Now()
		retryAfter = time.Time{}
		slog.Default().Info("raft automatic snapshot completed", "group_id", string(g.id), "node_id", uint64(g.nodeID), "snapshot_index", snapshotIndex, "entries_since_snapshot", entriesSinceSnapshot)
	}
}

func (g *Group) ReadDiagnostics() ReadDiagnostics {
	if g == nil {
		return ReadDiagnostics{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.readDiagnostics
}

func (g *Group) LinearizableRead(ctx context.Context) (ReadBarrierResult, error) {
	return g.linearizableRead(ctx, true)
}

// LinearizableReplicaRead asks the Raft leader for a fresh quorum ReadIndex
// via the local group, then waits for that index to apply locally. Unlike
// LinearizableRead, it expressly supports replicas; existing leader-only
// callers retain their routing and error behavior.
func (g *Group) LinearizableReplicaRead(ctx context.Context) (ReadBarrierResult, error) {
	if err := ctx.Err(); err != nil {
		return ReadBarrierResult{}, err
	}
	view := g.ReadinessState()
	if view.Unusable {
		return ReadBarrierResult{}, ErrReadinessRouteChanged
	}
	barrier, err := g.linearizableRead(ctx, false)
	if err != nil {
		return ReadBarrierResult{}, err
	}
	if view.Unusable || barrier.Index == 0 || barrier.Term != view.Term || g.ReadinessState() != view {
		return ReadBarrierResult{}, ErrReadinessRouteChanged
	}
	return barrier, ctx.Err()
}

func (g *Group) linearizableRead(ctx context.Context, requireLeader bool) (ReadBarrierResult, error) {
	if err := ctx.Err(); err != nil {
		return ReadBarrierResult{}, err
	}
	readCtx, ch, err := g.beginReadIndex(requireLeader)
	if err != nil {
		return ReadBarrierResult{}, err
	}
	if err := g.node.ReadIndex(ctx, []byte(readCtx)); err != nil {
		g.forgetReadWaiter(readCtx, readIndexOutcome{err: err})
		g.recordReadFailure(err)
		return ReadBarrierResult{}, err
	}
	select {
	case out := <-ch:
		if out.err != nil {
			g.recordReadFailure(out.err)
			return ReadBarrierResult{}, out.err
		}
		waitStarted := time.Now()
		if err := g.waitApplied(ctx, out.result.Index, true); err != nil {
			g.recordApplyWaitFailure(out.result.Index, time.Since(waitStarted), err)
			return ReadBarrierResult{}, err
		}
		g.recordReadSuccess(out.result.Index, time.Since(waitStarted))
		return out.result, nil
	case <-ctx.Done():
		g.forgetReadWaiter(readCtx, readIndexOutcome{err: ctx.Err()})
		g.recordReadFailure(ctx.Err())
		return ReadBarrierResult{}, ctx.Err()
	case <-g.readBarrierShutdown:
		g.forgetReadWaiter(readCtx, readIndexOutcome{err: ErrReadBarrierShutdown})
		g.recordReadFailure(ErrReadBarrierShutdown)
		return ReadBarrierResult{}, ErrReadBarrierShutdown
	case <-g.ctx.Done():
		err := g.ctx.Err()
		if err == nil {
			err = context.Canceled
		}
		g.forgetReadWaiter(readCtx, readIndexOutcome{err: err})
		g.recordReadFailure(err)
		return ReadBarrierResult{}, err
	}
}

func (g *Group) readBarriersClosed() bool {
	select {
	case <-g.readBarrierShutdown:
		return true
	default:
		return false
	}
}

func (g *Group) WaitApplied(ctx context.Context, index uint64) error {
	return g.waitApplied(ctx, index, false)
}

func (g *Group) waitApplied(ctx context.Context, index uint64, readBarrier bool) error {
	if index == 0 {
		return nil
	}
	var failure error
	err := WaitUntil(ctx, time.Millisecond, func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		if g.applyFailure != nil {
			failure = g.applyFailure
			return true
		}
		if readBarrier && g.readBarriersClosed() {
			failure = ErrReadBarrierShutdown
			return true
		}
		return g.appliedIndex >= index
	})
	if failure != nil {
		return failure
	}
	return err
}

func (g *Group) beginReadIndex(requireLeader bool) (string, chan readIndexOutcome, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.readDiagnostics.ReadIndexAttempts++
	if g.applyFailure != nil {
		g.recordReadFailureLocked(g.applyFailure)
		return "", nil, g.applyFailure
	}
	if g.readBarriersClosed() {
		g.recordReadFailureLocked(ErrReadBarrierShutdown)
		return "", nil, ErrReadBarrierShutdown
	}
	if g.leader == 0 {
		g.recordReadFailureLocked(ErrNoLeader)
		slog.Default().Warn("raft read-index failed", "group_id", string(g.id), "local_node_id", uint64(g.nodeID), "leader_node_id", uint64(g.leader), "reason", g.readDiagnostics.LastFailureReason)
		return "", nil, ErrNoLeader
	}
	if requireLeader && g.leader != g.nodeID {
		err := fmt.Errorf("%w: leader is %d", ErrNotLeader, g.leader)
		g.recordReadFailureLocked(err)
		slog.Default().Warn("raft read-index failed", "group_id", string(g.id), "local_node_id", uint64(g.nodeID), "leader_node_id", uint64(g.leader), "reason", g.readDiagnostics.LastFailureReason)
		return "", nil, err
	}
	var readCtx string
	if requireLeader {
		g.readSeq++
		readCtx = fmt.Sprintf("read-%d-%d", g.nodeID, g.readSeq)
	} else {
		// A peer response can outlive this process. Do not reuse a request
		// context after a follower restarts in the same Raft term.
		nonce, err := uuid.NewRandom()
		if err != nil {
			g.recordReadFailureLocked(err)
			return "", nil, err
		}
		readCtx = "replica-read-" + nonce.String()
	}
	ch := make(chan readIndexOutcome, 1)
	g.readWaiters[readCtx] = ch
	return readCtx, ch, nil
}

func (g *Group) Campaign(ctx context.Context) error {
	if err := g.ApplyFailure(); err != nil {
		return err
	}
	return g.node.Campaign(ctx)
}

func (g *Group) Propose(ctx context.Context, cmd RaftCommand) (ProposalResult, error) {
	g.mu.Lock()
	if g.applyFailure != nil {
		err := g.applyFailure
		g.mu.Unlock()
		return ProposalResult{}, err
	}
	g.mu.Unlock()
	timing := &ProposalTiming{}
	stepStart := time.Now()
	if err := cmd.Validate(g.partitionCount); err != nil {
		return ProposalResult{}, err
	}
	timing.Validate = time.Since(stepStart)
	stepStart = time.Now()
	data, err := EncodeCommand(cmd)
	if err != nil {
		return ProposalResult{}, err
	}
	timing.Encode = time.Since(stepStart)
	ch := make(chan proposalOutcome, 1)
	stepStart = time.Now()
	g.mu.Lock()
	if _, exists := g.waiters[cmd.CommandID]; exists {
		g.mu.Unlock()
		return ProposalResult{}, fmt.Errorf("duplicate in-flight command_id %q", cmd.CommandID)
	}
	g.waiters[cmd.CommandID] = ch
	if g.proposalTimings == nil {
		g.proposalTimings = map[string]*ProposalTiming{}
	}
	g.proposalTimings[cmd.CommandID] = timing
	g.mu.Unlock()
	waiterRegister := time.Since(stepStart)
	g.recordProposalTiming(cmd.CommandID, func(t *ProposalTiming) { t.WaiterRegister = waiterRegister })
	stepStart = time.Now()
	if err := g.node.Propose(ctx, data); err != nil {
		g.forgetWaiter(cmd.CommandID, proposalOutcome{err: err})
		return ProposalResult{}, err
	}
	nodePropose := time.Since(stepStart)
	g.recordProposalTiming(cmd.CommandID, func(t *ProposalTiming) { t.NodePropose = nodePropose })
	waitStart := time.Now()
	select {
	case out := <-ch:
		out.result.Timing.WaitApply = time.Since(waitStart)
		return out.result, out.err
	case <-ctx.Done():
		g.forgetWaiter(cmd.CommandID, proposalOutcome{err: ctx.Err()})
		return ProposalResult{}, ctx.Err()
	}
}

func (g *Group) run() {
	defer close(g.done)
	defer func() {
		// Stop the node before notifying waiters so no proposal can be accepted
		// after this cleanup. Completed proposals already have results; canceling
		// a remaining wait says nothing about the command's eventual outcome.
		g.node.Stop()
		err := g.ApplyFailure()
		if err == nil {
			err = context.Canceled
		}
		g.failWaiters(err)
	}()
	for {
		select {
		case <-g.ctx.Done():
			return
		case rd := <-g.node.Ready():
			if !g.processReady(rd) {
				return
			}
		}
	}
}

func (g *Group) processReady(rd raft.Ready) bool {
	g.backupMu.RLock()
	defer g.backupMu.RUnlock()
	if rd.SoftState != nil {
		g.mu.Lock()
		if leader := NodeID(rd.SoftState.Lead); leader != g.leader {
			g.leader = leader
			g.readinessGeneration++
		}
		localLeader := g.leader == g.nodeID
		g.mu.Unlock()
		if !localLeader {
			g.failReadWaiters(ErrNotLeader)
		}
	}
	if !raft.IsEmptySnap(rd.Snapshot) {
		g.mu.Lock()
		g.restoringSnapshot = true
		g.readinessGeneration++
		g.mu.Unlock()
		if err := g.storage.ApplySnapshot(rd.Snapshot); err != nil {
			g.fail(err)
			return false
		}
		if err := restoreStateMachineSnapshot(g.sm, rd.Snapshot); err != nil {
			g.fail(err)
			return false
		}
		g.markApplied(rd.Snapshot.Metadata.Index)
		g.mu.Lock()
		g.restoringSnapshot = false
		g.readinessGeneration++
		g.mu.Unlock()
	}
	// Persist entries before HardState. If appending fails, writing a commit
	// index first would leave durable metadata referring to entries that are not
	// durable and can make restart panic or skip the failed command.
	entryCommandIDs := commandIDsFromEntries(rd.Entries)
	if len(rd.Entries) > 0 {
		stepStart := time.Now()
		if err := g.storage.Append(rd.Entries); err != nil {
			g.fail(fmt.Errorf("persist raft entries: %w", err))
			return false
		}
		g.recordReadyBatchTiming(entryCommandIDs, func(t *ProposalTiming) {
			t.StorageAppend = time.Since(stepStart)
			t.ReadyEntries = len(rd.Entries)
		})
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		if err := g.storage.SetHardState(rd.HardState); err != nil {
			g.fail(fmt.Errorf("persist raft hard state: %w", err))
			return false
		}
		g.mu.Lock()
		if rd.HardState.Term != 0 {
			g.term = rd.HardState.Term
		}
		if rd.HardState.Commit != 0 {
			g.commitIndex = rd.HardState.Commit
		}
		g.mu.Unlock()
	}
	stepStart := time.Now()
	g.transport.Send(g.ctx, g.id, g.nodeID, rd.Messages)
	if len(rd.Messages) > 0 {
		g.recordReadyBatchTiming(entryCommandIDs, func(t *ProposalTiming) {
			t.MessageSend = time.Since(stepStart)
			t.ReadyMessages = len(rd.Messages)
		})
	}
	for _, entry := range rd.CommittedEntries {
		if err := g.applyEntry(entry); err != nil {
			g.fail(err)
			return false
		}
	}
	for _, readState := range rd.ReadStates {
		g.completeReadWaiter(string(readState.RequestCtx), readIndexOutcome{result: ReadBarrierResult{Index: readState.Index, Term: g.currentTerm()}})
	}
	g.node.Advance()
	return true
}

func commandIDsFromEntries(entries []raftpb.Entry) []string {
	ids := []string{}
	for _, entry := range entries {
		if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
			continue
		}
		cmd, err := DecodeCommand(entry.Data)
		if err != nil || cmd.CommandID == "" {
			continue
		}
		ids = append(ids, cmd.CommandID)
	}
	return ids
}

func (g *Group) recordReadyBatchTiming(commandIDs []string, fn func(*ProposalTiming)) {
	if len(commandIDs) == 0 || fn == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, id := range commandIDs {
		if timing := g.proposalTimings[id]; timing != nil {
			fn(timing)
		}
	}
}

func (g *Group) recordProposalTiming(commandID string, fn func(*ProposalTiming)) {
	if commandID == "" || fn == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if timing := g.proposalTimings[commandID]; timing != nil {
		fn(timing)
	}
}

func (g *Group) applyEntry(entry raftpb.Entry) error {
	if g.alreadyApplied(entry.Index) {
		return nil
	}
	if entry.Type == raftpb.EntryConfChange || entry.Type == raftpb.EntryConfChangeV2 {
		var cc raftpb.ConfChangeI
		if entry.Type == raftpb.EntryConfChange {
			var v1 raftpb.ConfChange
			if err := v1.Unmarshal(entry.Data); err != nil {
				return fmt.Errorf("decode raft conf change: %w", err)
			}
			cc = v1
		} else {
			var v2 raftpb.ConfChangeV2
			if err := v2.Unmarshal(entry.Data); err != nil {
				return fmt.Errorf("decode raft conf change v2: %w", err)
			}
			cc = v2
		}
		g.invalidateReadiness()
		cs := g.node.ApplyConfChange(cc)
		if store, ok := g.storage.(interface{ SetConfState(raftpb.ConfState) error }); ok {
			if err := store.SetConfState(*cs); err != nil {
				return fmt.Errorf("persist raft conf state: %w", err)
			}
		}
		g.markApplied(entry.Index)
		return nil
	}
	if entry.Type != raftpb.EntryNormal || len(entry.Data) == 0 {
		g.markApplied(entry.Index)
		return nil
	}
	cmd, err := DecodeCommand(entry.Data)
	var applyDuration time.Duration
	if err == nil {
		stepStart := time.Now()
		err = g.sm.ApplyCommand(g.ctx, ApplyContext{RaftIndex: entry.Index, RaftTerm: entry.Term}, cmd)
		applyDuration = time.Since(stepStart)
		g.recordProposalTiming(cmd.CommandID, func(t *ProposalTiming) { t.StateMachineApply = applyDuration })
	} else {
		err = NewFatalApplyError(err)
	}
	if err != nil && !IsCommandRejection(err) && !IsFatalApplyError(err) {
		err = NewFatalApplyError(err)
	}
	// Deterministic command rejections are committed Raft entries: they advance
	// the applied index and do not make the group unusable. Do not fail an
	// unrelated ReadIndex waiter because a conditional command was rejected;
	// the corresponding ReadState will still complete after this entry applies.
	if IsFatalApplyError(err) {
		g.failReadWaiters(err)
	}
	if cmd.CommandID != "" {
		g.completeWaiter(cmd.CommandID, proposalOutcome{result: ProposalResult{Index: entry.Index, Term: entry.Term}, err: err})
	}
	if IsFatalApplyError(err) {
		return err
	}
	g.markApplied(entry.Index)
	return nil
}

func (g *Group) alreadyApplied(index uint64) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return index != 0 && index <= g.appliedIndex
}

func (g *Group) markApplied(index uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if index > g.appliedIndex {
		g.appliedIndex = index
	}
}

func (g *Group) completeWaiter(commandID string, out proposalOutcome) {
	if commandID == "" {
		return
	}
	g.mu.Lock()
	ch := g.waiters[commandID]
	delete(g.waiters, commandID)
	if timing := g.proposalTimings[commandID]; timing != nil {
		out.result.Timing = *timing
		delete(g.proposalTimings, commandID)
	}
	g.mu.Unlock()
	if ch != nil {
		ch <- out
	}
}

func (g *Group) forgetWaiter(commandID string, out proposalOutcome) { g.completeWaiter(commandID, out) }

func (g *Group) fail(err error) {
	if err == nil {
		err = errors.New("raft group stopped after an unknown apply failure")
	}
	g.mu.Lock()
	if g.applyFailure == nil {
		g.applyFailure = err
	}
	g.leader = 0
	failure := g.applyFailure
	g.mu.Unlock()
	slog.Default().Error("raft group apply stopped", "group_id", string(g.id), "node_id", uint64(g.nodeID), "error", failure)
	g.failWaiters(failure)
}

func (g *Group) failWaiters(err error) {
	g.mu.Lock()
	waiters := g.waiters
	g.waiters = map[string]chan proposalOutcome{}
	g.proposalTimings = map[string]*ProposalTiming{}
	readWaiters := g.readWaiters
	g.readWaiters = map[string]chan readIndexOutcome{}
	g.mu.Unlock()
	for _, ch := range waiters {
		ch <- proposalOutcome{err: err}
	}
	for _, ch := range readWaiters {
		ch <- readIndexOutcome{err: err}
	}
}

func (g *Group) currentTerm() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.term
}

func (g *Group) completeReadWaiter(readCtx string, out readIndexOutcome) {
	if readCtx == "" {
		return
	}
	g.mu.Lock()
	ch := g.readWaiters[readCtx]
	delete(g.readWaiters, readCtx)
	g.mu.Unlock()
	if ch != nil {
		ch <- out
	}
}

func (g *Group) forgetReadWaiter(readCtx string, out readIndexOutcome) {
	g.completeReadWaiter(readCtx, out)
}

func (g *Group) failReadWaiters(err error) {
	g.mu.Lock()
	readWaiters := g.readWaiters
	g.readWaiters = map[string]chan readIndexOutcome{}
	g.mu.Unlock()
	for _, ch := range readWaiters {
		ch <- readIndexOutcome{err: err}
	}
}

func (g *Group) recordReadSuccess(index uint64, applyWait time.Duration) {
	g.mu.Lock()
	g.readDiagnostics.ReadIndexSuccesses++
	g.readDiagnostics.LastReadIndex = index
	g.readDiagnostics.LastAppliedWaitSuccess = index
	g.readDiagnostics.LastAppliedWaitDuration = applyWait
	groupID, nodeID := g.id, g.nodeID
	g.mu.Unlock()
	if applyWait >= slowRaftReadApplyWait {
		slog.Default().Warn("raft read apply wait was slow", "group_id", string(groupID), "local_node_id", uint64(nodeID), "read_index", index, "duration_ms", applyWait.Milliseconds())
	}
}

func (g *Group) recordReadFailure(err error) {
	g.mu.Lock()
	g.recordReadFailureLocked(err)
	groupID, nodeID, leader, reason := g.id, g.nodeID, g.leader, g.readDiagnostics.LastFailureReason
	g.mu.Unlock()
	slog.Default().Warn("raft read-index failed", "group_id", string(groupID), "local_node_id", uint64(nodeID), "leader_node_id", uint64(leader), "reason", reason)
}

func (g *Group) recordReadFailureLocked(err error) {
	g.readDiagnostics.ReadIndexFailures++
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		g.readDiagnostics.ReadIndexTimeouts++
	}
	if errors.Is(err, ErrNoLeader) {
		g.readDiagnostics.ReadIndexNoLeader++
	}
	if errors.Is(err, ErrNotLeader) {
		g.readDiagnostics.ReadIndexNotLeader++
	}
	g.readDiagnostics.LastFailureAt = time.Now().UTC()
	g.readDiagnostics.LastFailureReason = readFailureReason(err)
}

func (g *Group) recordApplyWaitFailure(index uint64, applyWait time.Duration, err error) {
	g.mu.Lock()
	g.readDiagnostics.ReadIndexFailures++
	g.readDiagnostics.ApplyWaitFailures++
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		g.readDiagnostics.ReadIndexTimeouts++
	}
	g.readDiagnostics.LastAppliedWaitIndex = index
	g.readDiagnostics.LastAppliedWaitDuration = applyWait
	g.readDiagnostics.LastFailureAt = time.Now().UTC()
	g.readDiagnostics.LastFailureReason = "apply_wait_" + readFailureReason(err)
	groupID, nodeID, leader, reason := g.id, g.nodeID, g.leader, g.readDiagnostics.LastFailureReason
	g.mu.Unlock()
	slog.Default().Warn("raft read apply wait failed", "group_id", string(groupID), "local_node_id", uint64(nodeID), "leader_node_id", uint64(leader), "read_index", index, "duration_ms", applyWait.Milliseconds(), "reason", reason)
}

func readFailureReason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrNoLeader):
		return "no_leader"
	case errors.Is(err, ErrNotLeader):
		return "not_leader"
	case errors.Is(err, ErrReadBarrierShutdown):
		return "shutdown"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "error"
	}
}

func WaitUntil(ctx context.Context, interval time.Duration, fn func() bool) error {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if fn() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
