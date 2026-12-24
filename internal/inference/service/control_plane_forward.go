package service

import (
	"context"
	"encoding/json"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
)

// ControlPlaneReadForwarder routes authenticated public control-plane reads to
// the System leader. It is deliberately a full-read bridge: followers never
// serve local control-plane state as a substitute for leader routing.
type ControlPlaneReadForwarder interface {
	ForwardInferenceControlPlaneRead(context.Context, string, []byte) ([]byte, bool, error)
}

func (m *Module) WithControlPlaneReadForwarder(forwarder ControlPlaneReadForwarder) *Module {
	m.mu.Lock()
	m.controlPlaneReadForwarder = forwarder
	m.mu.Unlock()
	return m
}

func (m *Module) controlPlaneReadForwarderForReplica(ctx context.Context) ControlPlaneReadForwarder {
	if inferenceruntime.IsManagedQueryContext(ctx) || inferenceruntime.IsForwardedControlPlaneReadContext(ctx) {
		return nil
	}
	m.mu.Lock()
	groups, forwarder := m.raftGroups, m.controlPlaneReadForwarder
	m.mu.Unlock()
	if groups == nil || forwarder == nil {
		return nil
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 || group.Leader() == groups.NodeID() {
		return nil
	}
	return forwarder
}

func (m *Module) forwardControlPlaneRead(ctx context.Context, operation string, input, output any) (bool, error) {
	forwarder := m.controlPlaneReadForwarderForReplica(ctx)
	if forwarder == nil {
		return false, nil
	}
	payload, err := json.Marshal(input)
	if err != nil {
		return true, err
	}
	encoded, forwarded, err := forwarder.ForwardInferenceControlPlaneRead(ctx, operation, payload)
	if err != nil || !forwarded {
		return forwarded, err
	}
	if err := json.Unmarshal(encoded, output); err != nil {
		return true, err
	}
	return true, nil
}
