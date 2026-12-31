package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	consensustestutil "github.com/myceldb/mycel/internal/clustering/consensus/testutil"
)

type controlPlaneReadForwarderFunc func(context.Context, string, []byte) ([]byte, bool, error)

func (f controlPlaneReadForwarderFunc) ForwardInferenceControlPlaneRead(ctx context.Context, operation string, payload []byte) ([]byte, bool, error) {
	return f(ctx, operation, payload)
}

func TestControlPlaneReadForwardingRoutesFollowerToSystemLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	peers := []consensus.NodeID{1, 2, 3}
	factory := consensus.StateMachineFactoryFunc{
		System: func() consensus.StateMachine { return consensus.NewSystemStateMachine() },
		Partition: func(uint32) consensus.StateMachine {
			return consensus.StateMachineFunc(func(context.Context, consensus.ApplyContext, consensus.RaftCommand) error { return nil })
		},
	}
	groups, err := consensustestutil.StartInMemoryMultiGroupCluster(ctx, consensus.MultiGroupOptions{
		PeerNodeIDs: peers, PartitionCount: 1, StateMachines: factory, ElectionTick: 5, HeartbeatTick: 1, DeferPartitionGroups: true,
	})
	if err != nil {
		t.Fatalf("start in-memory Raft cluster: %v", err)
	}
	defer func() {
		for _, group := range groups {
			group.Stop()
		}
	}()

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
