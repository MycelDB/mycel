package testutil

import (
	"context"
	"fmt"

	"github.com/myceldb/mycel/internal/clustering/consensus"
)

// StartInMemoryMultiGroupCluster starts one MultiGroup per configured peer and
// connects their Raft messages through an in-process router. The returned
// groups remain owned by the caller and must be stopped there.
func StartInMemoryMultiGroupCluster(ctx context.Context, opts consensus.MultiGroupOptions) (map[consensus.NodeID]*consensus.MultiGroup, error) {
	return StartInMemoryMultiGroupClusterWithFactory(ctx, opts, func(consensus.NodeID) consensus.StateMachineFactory {
		return opts.StateMachines
	})
}

// StartInMemoryMultiGroupClusterWithFactory is StartInMemoryMultiGroupCluster
// with a node-specific state-machine factory, useful when each node owns its
// own subsystem module instance.
func StartInMemoryMultiGroupClusterWithFactory(ctx context.Context, opts consensus.MultiGroupOptions, factory func(consensus.NodeID) consensus.StateMachineFactory) (map[consensus.NodeID]*consensus.MultiGroup, error) {
	if len(opts.PeerNodeIDs) == 0 {
		return nil, fmt.Errorf("Raft peer node IDs are required")
	}
	if factory == nil {
		return nil, fmt.Errorf("Raft state-machine factory is required")
	}
	router := consensus.NewLocalMessageRouter()
	transport := consensus.RoutedTransport{Resolver: consensus.ResolverFunc(func(consensus.NodeID) (consensus.MessageSender, bool) {
		return router, true
	})}
	groups := make(map[consensus.NodeID]*consensus.MultiGroup, len(opts.PeerNodeIDs))
	for _, nodeID := range opts.PeerNodeIDs {
		nodeOpts := opts
		nodeOpts.NodeID = nodeID
		nodeOpts.PeerNodeIDs = append([]consensus.NodeID(nil), opts.PeerNodeIDs...)
		nodeOpts.Transport = transport
		nodeOpts.StateMachines = factory(nodeID)
		if nodeOpts.StateMachines == nil {
			for _, started := range groups {
				started.Stop()
			}
			return nil, fmt.Errorf("Raft state-machine factory for node %d is required", nodeID)
		}
		group, err := consensus.StartMultiGroup(ctx, nodeOpts)
		if err != nil {
			for _, started := range groups {
				started.Stop()
			}
			return nil, fmt.Errorf("start in-memory Raft group for node %d: %w", nodeID, err)
		}
		groups[nodeID] = group
	}
	for _, group := range groups {
		for _, raftGroup := range group.Groups() {
			router.Register(raftGroup)
		}
	}
	return groups, nil
}
