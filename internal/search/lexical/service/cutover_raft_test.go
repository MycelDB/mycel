package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	"github.com/myceldb/mycel/internal/wal"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

type cutoverGateRecorder struct {
	mu     sync.Mutex
	values []bool
}

func (r *cutoverGateRecorder) SetLegacyWritesEnabled(enabled bool) error {
	r.mu.Lock()
	r.values = append(r.values, enabled)
	r.mu.Unlock()
	return nil
}

func (r *cutoverGateRecorder) last() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.values) > 0 && r.values[len(r.values)-1]
}

func TestReplicatedCutoverStateMachinePromotesAndRollsBackAllReplicas(t *testing.T) {
	authorities := make([]*ReplicatedCutoverAuthority, 0, 3)
	gates := make([]*cutoverGateRecorder, 0, 3)
	for nodeID := uint64(1); nodeID <= 3; nodeID++ {
		gate := &cutoverGateRecorder{}
		authority, err := NewReplicatedCutoverAuthority(consensus.NodeID(nodeID), 3, gate)
		if err != nil {
			t.Fatal(err)
		}
		authorities = append(authorities, authority)
		gates = append(gates, gate)
	}
	scopes := []CutoverScope{{IndexVersionID: "version-a", SpaceID: "space-a", DomainID: "domain-a", Revision: 17}}
	challenge, err := normalizeCutoverChallenge(CutoverChallenge{ID: "promotion-1", Kind: CutoverChallengePromote, ExpectedAuthorityRevision: 1, QualificationDigest: "qualification", Scopes: scopes})
	if err != nil {
		t.Fatal(err)
	}
	applyCutoverCommandToAll(t, authorities, lexicalCutoverRaftRecordBegin, cutoverBeginPayload{Challenge: challenge})
	for nodeID := uint64(1); nodeID <= 3; nodeID++ {
		applyCutoverCommandToAll(t, authorities, lexicalCutoverRaftRecordAck, CutoverAcknowledgement{ChallengeID: challenge.ID, NodeID: nodeID, Ready: true, Digest: challenge.PlanDigest})
	}
	next := lexicalcutover.State{
		Authority: lexicalcutover.AuthorityNative, Revision: 2, QualificationDigest: "qualification",
		CompleteIndexVersionIDs: []string{"version-a"}, SourceRevisions: map[string]uint64{"space-a\x00domain-a": 17}, LegacyWritesEnabled: false,
	}
	applyCutoverCommandToAll(t, authorities, lexicalCutoverRaftRecordTransition, cutoverTransitionPayload{ExpectedRevision: 1, ChallengeID: challenge.ID, Next: next})
	for index, authority := range authorities {
		state, active, acknowledgements := authority.ReplicatedState()
		if state.Authority != lexicalcutover.AuthorityNative || state.Revision != 2 || active != nil || len(acknowledgements) != 0 || gates[index].last() {
			t.Fatalf("replica %d after promotion: state=%+v challenge=%+v acknowledgements=%v gate=%v", index+1, state, active, acknowledgements, gates[index].last())
		}
	}

	rollback, err := normalizeCutoverChallenge(CutoverChallenge{ID: "rollback-1", Kind: CutoverChallengeRollback, ExpectedAuthorityRevision: 2, Scopes: scopes})
	if err != nil {
		t.Fatal(err)
	}
	applyCutoverCommandToAll(t, authorities, lexicalCutoverRaftRecordBegin, cutoverBeginPayload{Challenge: rollback})
	acks := map[uint64]CutoverAcknowledgement{}
	for nodeID := uint64(1); nodeID <= 3; nodeID++ {
		ack := CutoverAcknowledgement{ChallengeID: rollback.ID, NodeID: nodeID, Ready: true, Digest: "catchup-node", CatchupRevision: 17}
		acks[nodeID] = ack
		applyCutoverCommandToAll(t, authorities, lexicalCutoverRaftRecordAck, ack)
	}
	catchupDigest, catchupRevision, err := aggregateRollbackAcknowledgements(rollback.ID, acks, 3)
	if err != nil {
		t.Fatal(err)
	}
	next.Authority = lexicalcutover.AuthorityLegacy
	next.Revision = 3
	next.RollbackCatchupDigest = catchupDigest
	next.RollbackCatchupRevision = catchupRevision
	next.LegacyWritesEnabled = true
	applyCutoverCommandToAll(t, authorities, lexicalCutoverRaftRecordTransition, cutoverTransitionPayload{ExpectedRevision: 2, ChallengeID: rollback.ID, Next: next})
	for index, authority := range authorities {
		state, active, _ := authority.ReplicatedState()
		if state.Authority != lexicalcutover.AuthorityLegacy || state.Revision != 3 || active != nil || !gates[index].last() {
			t.Fatalf("replica %d after rollback: state=%+v challenge=%+v gate=%v", index+1, state, active, gates[index].last())
		}
	}

	snapshot, err := authorities[0].Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restoredGate := &cutoverGateRecorder{}
	restored, err := NewReplicatedCutoverAuthority(1, 3, restoredGate)
	if err != nil {
		t.Fatal(err)
	}
	if err := restored.RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	state, _, _ := restored.ReplicatedState()
	if state.Revision != 3 || state.Authority != lexicalcutover.AuthorityLegacy || !restoredGate.last() {
		t.Fatalf("restored state=%+v gate=%v", state, restoredGate.last())
	}
}

func TestReplicatedCutoverRejectsTransitionWithoutEveryReplicaAcknowledgement(t *testing.T) {
	authority, err := NewReplicatedCutoverAuthority(1, 3, &cutoverGateRecorder{})
	if err != nil {
		t.Fatal(err)
	}
	scopes := []CutoverScope{{IndexVersionID: "version-a", SpaceID: "space-a", DomainID: "domain-a", Revision: 9}}
	challenge, err := normalizeCutoverChallenge(CutoverChallenge{ID: "promotion-1", Kind: CutoverChallengePromote, ExpectedAuthorityRevision: 1, QualificationDigest: "qualification", Scopes: scopes})
	if err != nil {
		t.Fatal(err)
	}
	applyCutoverCommand(t, authority, lexicalCutoverRaftRecordBegin, cutoverBeginPayload{Challenge: challenge})
	applyCutoverCommand(t, authority, lexicalCutoverRaftRecordAck, CutoverAcknowledgement{ChallengeID: challenge.ID, NodeID: 1, Ready: true, Digest: challenge.PlanDigest})
	next := lexicalcutover.State{Authority: lexicalcutover.AuthorityNative, Revision: 2, QualificationDigest: "qualification", CompleteIndexVersionIDs: []string{"version-a"}, SourceRevisions: map[string]uint64{"space-a\x00domain-a": 9}}
	err = applyCutoverCommandError(authority, lexicalCutoverRaftRecordTransition, cutoverTransitionPayload{ExpectedRevision: 1, ChallengeID: challenge.ID, Next: next})
	if !consensus.IsCommandRejection(err) || !errors.Is(err, lexicalcutover.ErrPrecondition) {
		t.Fatalf("transition error=%v", err)
	}
	state, active, acknowledgements := authority.ReplicatedState()
	if state.Revision != 1 || active == nil || len(acknowledgements) != 1 {
		t.Fatalf("state changed after rejected transition: state=%+v challenge=%+v acknowledgements=%v", state, active, acknowledgements)
	}
}

type cutoverRaftTransport struct {
	mu     sync.RWMutex
	groups map[consensus.GroupID]map[consensus.NodeID]*consensus.Group
	drop   map[consensus.NodeID]bool
}

func newCutoverRaftTransport() *cutoverRaftTransport {
	return &cutoverRaftTransport{groups: map[consensus.GroupID]map[consensus.NodeID]*consensus.Group{}, drop: map[consensus.NodeID]bool{}}
}

func (t *cutoverRaftTransport) register(groupID consensus.GroupID, nodeID consensus.NodeID, group *consensus.Group) {
	t.mu.Lock()
	if t.groups[groupID] == nil {
		t.groups[groupID] = map[consensus.NodeID]*consensus.Group{}
	}
	t.groups[groupID][nodeID] = group
	delete(t.drop, nodeID)
	t.mu.Unlock()
}

func (t *cutoverRaftTransport) stopNode(nodeID consensus.NodeID) {
	t.mu.Lock()
	t.drop[nodeID] = true
	for groupID := range t.groups {
		delete(t.groups[groupID], nodeID)
	}
	t.mu.Unlock()
}

func (t *cutoverRaftTransport) Send(ctx context.Context, groupID consensus.GroupID, _ consensus.NodeID, messages []raftpb.Message) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, message := range messages {
		to := consensus.NodeID(message.To)
		if t.drop[to] {
			continue
		}
		group := t.groups[groupID][to]
		if group == nil {
			continue
		}
		copyMessage := message
		go func() { _ = group.Step(ctx, copyMessage) }()
	}
}

func TestReplicatedCutoverUsesSystemRaftCASAcrossLeaderChange(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	transport := newCutoverRaftTransport()
	peers := []consensus.NodeID{1, 2, 3}
	authorities := map[consensus.NodeID]*ReplicatedCutoverAuthority{}
	groups := map[consensus.NodeID]*consensus.MultiGroup{}
	var groupsMu sync.RWMutex
	controllers := map[consensus.NodeID]*lexicalcutover.Controller{}
	for _, nodeID := range peers {
		gate := &cutoverGateRecorder{}
		authority, err := NewReplicatedCutoverAuthority(nodeID, 3, gate)
		if err != nil {
			t.Fatal(err)
		}
		multi, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID: nodeID, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport, DeferPartitionGroups: true,
			StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return authority }, Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} }},
			ElectionTick:  5, HeartbeatTick: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		authority.AttachGroups(multi)
		controller, err := lexicalcutover.NewPersistent(authority, gate)
		if err != nil {
			t.Fatal(err)
		}
		authorities[nodeID] = authority
		groups[nodeID] = multi
		controllers[nodeID] = controller
		for _, status := range multi.Status() {
			group, ok := multi.Group(status.GroupID)
			if !ok {
				t.Fatalf("group %s missing", status.GroupID)
			}
			transport.register(status.GroupID, nodeID, group)
		}
	}
	defer func() {
		for _, multi := range groups {
			multi.Stop()
		}
	}()
	stopTick := make(chan struct{})
	tickDone := make(chan struct{})
	defer func() {
		close(stopTick)
		<-tickDone
	}()
	go func() {
		defer close(tickDone)
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopTick:
				return
			case <-ticker.C:
				groupsMu.RLock()
				for _, multi := range groups {
					multi.Tick()
				}
				groupsMu.RUnlock()
			}
		}
	}()
	leader := waitCutoverRaftLeader(t, ctx, groups, 0)
	scopes := []CutoverScope{{IndexVersionID: "version-a", SpaceID: "space-a", DomainID: "domain-a", Revision: 31}}
	challenge, err := authorities[3].BeginChallenge(ctx, CutoverChallengePromote, 1, "qualification", scopes)
	if err != nil {
		t.Fatal(err)
	}
	for _, nodeID := range peers {
		if err := authorities[nodeID].Acknowledge(ctx, CutoverAcknowledgement{ChallengeID: challenge.ID, Ready: true, Digest: challenge.PlanDigest}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := authorities[2].WaitForAcknowledgements(ctx, challenge); err != nil {
		t.Fatal(err)
	}
	promoted, err := controllers[2].Promote(lexicalcutover.Evidence{
		ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "qualification",
		CompleteIndexVersionIDs: []string{"version-a"}, SourceRevisions: map[string]uint64{"space-a\x00domain-a": 31},
	})
	if err != nil {
		t.Fatal(err)
	}
	if promoted.Authority != lexicalcutover.AuthorityNative || promoted.Revision != 2 {
		t.Fatalf("promoted state=%+v", promoted)
	}
	for _, authority := range authorities {
		state, err := authority.LoadContext(ctx)
		if err != nil || state.Authority != lexicalcutover.AuthorityNative || state.Revision != 2 {
			t.Fatalf("replicated promotion state=%+v err=%v", state, err)
		}
	}

	groups[leader].Stop()
	transport.stopNode(leader)
	newLeader := waitCutoverRaftLeader(t, ctx, groups, leader)
	var coordinator consensus.NodeID
	for nodeID := range groups {
		if nodeID != newLeader && nodeID != leader {
			coordinator = nodeID
			break
		}
	}
	rollback, err := authorities[coordinator].BeginChallenge(ctx, CutoverChallengeRollback, 2, "", scopes)
	if err != nil {
		t.Fatal(err)
	}
	acks := map[uint64]CutoverAcknowledgement{}
	for _, nodeID := range peers {
		ack := CutoverAcknowledgement{ChallengeID: rollback.ID, Ready: true, Digest: "catchup", CatchupRevision: 31}
		if nodeID == leader {
			// The failed member cannot acknowledge the new challenge, so exact
			// all-member rollback must remain unavailable rather than silently
			// weakening the cluster-wide barrier.
			continue
		}
		if err := authorities[nodeID].Acknowledge(ctx, ack); err != nil {
			t.Fatal(err)
		}
		ack.NodeID = uint64(nodeID)
		acks[uint64(nodeID)] = ack
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 150*time.Millisecond)
	if _, err := authorities[coordinator].WaitForAcknowledgements(waitCtx, rollback); err == nil {
		waitCancel()
		t.Fatal("rollback unexpectedly ignored the unavailable cluster member")
	}
	waitCancel()

	restartedGate := &cutoverGateRecorder{}
	restartedAuthority, err := NewReplicatedCutoverAuthority(leader, 3, restartedGate)
	if err != nil {
		t.Fatal(err)
	}
	restartedGroups, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
		NodeID: leader, PeerNodeIDs: peers, PartitionCount: 1, Transport: transport, DeferPartitionGroups: true,
		StateMachines: consensus.StateMachineFactoryFunc{System: func() consensus.StateMachine { return restartedAuthority }, Partition: func(uint32) consensus.StateMachine { return &consensus.MemoryStateMachine{} }},
		ElectionTick:  5, HeartbeatTick: 1, RecoverEmptyStorageRejoin: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	restartedAuthority.AttachGroups(restartedGroups)
	restartedController, err := lexicalcutover.NewPersistent(restartedAuthority, restartedGate)
	if err != nil {
		t.Fatal(err)
	}
	groupsMu.Lock()
	groups[leader] = restartedGroups
	groupsMu.Unlock()
	authorities[leader] = restartedAuthority
	controllers[leader] = restartedController
	for _, status := range restartedGroups.Status() {
		group, ok := restartedGroups.Group(status.GroupID)
		if !ok {
			t.Fatalf("restarted group %s missing", status.GroupID)
		}
		transport.register(status.GroupID, leader, group)
	}
	deadline := time.NewTicker(10 * time.Millisecond)
	defer deadline.Stop()
	for {
		state, _, _ := restartedAuthority.ReplicatedState()
		if state.Revision == 2 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-deadline.C:
		}
	}
	if err := restartedAuthority.Acknowledge(ctx, CutoverAcknowledgement{ChallengeID: rollback.ID, Ready: true, Digest: "catchup", CatchupRevision: 31}); err != nil {
		t.Fatal(err)
	}
	acknowledgements, err := authorities[coordinator].WaitForAcknowledgements(ctx, rollback)
	if err != nil {
		t.Fatal(err)
	}
	catchupDigest, catchupRevision, err := authorities[coordinator].AggregateRollback(rollback, acknowledgements)
	if err != nil {
		t.Fatal(err)
	}
	rolledBack, err := controllers[coordinator].Rollback(lexicalcutover.RollbackEvidence{ExpectedRevision: 2, LegacyCaughtUp: true, CatchupRevision: catchupRevision, CatchupDigest: catchupDigest})
	if err != nil {
		t.Fatal(err)
	}
	if rolledBack.Authority != lexicalcutover.AuthorityLegacy || rolledBack.Revision != 3 {
		t.Fatalf("rolled back state=%+v", rolledBack)
	}
	for _, authority := range authorities {
		state, err := authority.LoadContext(ctx)
		if err != nil || state.Authority != lexicalcutover.AuthorityLegacy || state.Revision != 3 {
			t.Fatalf("replicated rollback state=%+v err=%v", state, err)
		}
	}
}

func waitCutoverRaftLeader(t *testing.T, ctx context.Context, groups map[consensus.NodeID]*consensus.MultiGroup, previous consensus.NodeID) consensus.NodeID {
	t.Helper()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		for nodeID, multi := range groups {
			group, ok := multi.Group(consensus.SystemGroupID)
			if !ok {
				continue
			}
			leader := group.Leader()
			if leader != 0 && leader != previous {
				if _, exists := groups[leader]; exists {
					_ = nodeID
					return leader
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func applyCutoverCommandToAll(t *testing.T, authorities []*ReplicatedCutoverAuthority, recordType wal.RecordType, payload any) {
	t.Helper()
	for _, authority := range authorities {
		applyCutoverCommand(t, authority, recordType, payload)
	}
}

func applyCutoverCommand(t *testing.T, authority *ReplicatedCutoverAuthority, recordType wal.RecordType, payload any) {
	t.Helper()
	if err := applyCutoverCommandError(authority, recordType, payload); err != nil {
		t.Fatal(err)
	}
}

func applyCutoverCommandError(authority *ReplicatedCutoverAuthority, recordType wal.RecordType, payload any) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	command := consensus.NewCommand(consensus.CommandScopeSystem, recordType, encoded, "command")
	return authority.ApplyCommand(context.Background(), consensus.ApplyContext{}, command)
}
