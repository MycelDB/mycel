package service

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	raftpb "go.etcd.io/raft/v3/raftpb"
)

type controlPlaneReadForwarderFunc func(context.Context, string, []byte) ([]byte, bool, error)

func (f controlPlaneReadForwarderFunc) ForwardInferenceControlPlaneRead(ctx context.Context, operation string, payload []byte) ([]byte, bool, error) {
	return f(ctx, operation, payload)
}

type controlPlaneReadTestTransport struct {
	mu     sync.RWMutex
	groups map[consensus.GroupID]map[consensus.NodeID]*consensus.Group
}

func newControlPlaneReadTestTransport() *controlPlaneReadTestTransport {
	return &controlPlaneReadTestTransport{groups: map[consensus.GroupID]map[consensus.NodeID]*consensus.Group{}}
}

func (t *controlPlaneReadTestTransport) register(groupID consensus.GroupID, nodeID consensus.NodeID, group *consensus.Group) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.groups[groupID] == nil {
		t.groups[groupID] = map[consensus.NodeID]*consensus.Group{}
	}
	t.groups[groupID][nodeID] = group
}

func (t *controlPlaneReadTestTransport) Send(ctx context.Context, groupID consensus.GroupID, _ consensus.NodeID, messages []raftpb.Message) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, message := range messages {
		target := t.groups[groupID][consensus.NodeID(message.To)]
		if target == nil {
			continue
		}
		message := message
		go func() { _ = target.Step(ctx, message) }()
	}
}

func TestControlPlaneReadForwardingRoutesFollowerToSystemLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	transport := newControlPlaneReadTestTransport()
	peers := []consensus.NodeID{1, 2, 3}
	groups := make(map[consensus.NodeID]*consensus.MultiGroup, len(peers))
	defer func() {
		for _, group := range groups {
			group.Stop()
		}
	}()
	factory := consensus.StateMachineFactoryFunc{
		System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() },
		Partition: func(uint32) consensus.StateMachine {
			return consensus.StateMachineFunc(func(context.Context, consensus.ApplyContext, consensus.RaftCommand) error { return nil })
		},
	}
	for _, nodeID := range peers {
		group, err := consensus.StartMultiGroup(ctx, consensus.MultiGroupOptions{
			NodeID:               nodeID,
			PeerNodeIDs:          peers,
			PartitionCount:       1,
			Transport:            transport,
			StateMachines:        factory,
			ElectionTick:         5,
			HeartbeatTick:        1,
			DeferPartitionGroups: true,
		})
		if err != nil {
			t.Fatalf("StartMultiGroup(%d): %v", nodeID, err)
		}
		groups[nodeID] = group
		system, ok := group.Group(consensus.SystemGroupID)
		if !ok {
			t.Fatalf("system group missing on node %d", nodeID)
		}
		transport.register(consensus.SystemGroupID, nodeID, system)
	}

	var leader consensus.NodeID
	if err := consensus.TickUntil(ctx, 10*time.Millisecond, func() {
		for _, group := range groups {
			group.Tick()
		}
	}, func() bool {
		counts := map[consensus.NodeID]int{}
		for _, group := range groups {
			system, ok := group.Group(consensus.SystemGroupID)
			if !ok {
				continue
			}
			if leader := system.Leader(); leader != 0 {
				counts[leader]++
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
		t.Fatalf("system leader not elected: %v", err)
	}

	var follower *consensus.MultiGroup
	for nodeID, group := range groups {
		if nodeID != leader {
			follower = group
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower selected")
	}
	module := NewModule()
	var calls int
	module.raftGroups = follower
	module.controlPlaneReadForwarder = controlPlaneReadForwarderFunc(func(_ context.Context, operation string, payload []byte) ([]byte, bool, error) {
		calls++
		var input struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(payload, &input); err != nil || operation != "get_profile" || input.ID != "profile-1" {
			t.Fatalf("forwarded request operation=%q payload=%s err=%v", operation, payload, err)
		}
		return []byte(`{"id":"profile-1"}`), true, nil
	})
	var output struct {
		ID string `json:"id"`
	}
	forwarded, err := module.forwardControlPlaneRead(ctx, "get_profile", struct {
		ID string `json:"id"`
	}{"profile-1"}, &output)
	if err != nil || !forwarded || calls != 1 || output.ID != "profile-1" {
		t.Fatalf("follower forward=%t calls=%d output=%+v err=%v", forwarded, calls, output, err)
	}

	module.raftGroups = groups[leader]
	forwarded, err = module.forwardControlPlaneRead(ctx, "get_profile", struct {
		ID string `json:"id"`
	}{"profile-1"}, &output)
	if err != nil || forwarded || calls != 1 {
		t.Fatalf("leader unexpectedly forwarded=%t calls=%d err=%v", forwarded, calls, err)
	}
}
