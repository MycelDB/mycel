package consensus

import (
	"context"
	"errors"

	"go.etcd.io/raft/v3"
)

// ReadinessState identifies the current local routing view. Generation changes
// when we observe a leader transition, configuration entry or snapshot.
type ReadinessState struct {
	Leader     NodeID
	Term       uint64
	Generation uint64
	Unusable   bool
}

type ReadinessProofRequest struct {
	ClusterID string
	GroupID   GroupID
	Leader    NodeID
	Term      uint64
	Voters    []NodeID
}

var ErrReadinessRouteChanged = errors.New("raft readiness route or voter configuration changed")

func (g *Group) ReadinessState() ReadinessState {
	g.mu.Lock()
	defer g.mu.Unlock()
	return ReadinessState{Leader: g.leader, Term: g.term, Generation: g.readinessGeneration, Unusable: g.restoringSnapshot || g.applyFailure != nil || g.ctx.Err() != nil || g.readBarriersClosed()}
}

func (g *Group) invalidateReadiness() {
	g.mu.Lock()
	g.readinessGeneration++
	g.mu.Unlock()
}

// VerifyReadiness runs the same quorum-confirmed, applied read barrier used by
// strong graph reads, but without consulting user data or proposing an entry.
func (g *Group) VerifyReadiness(ctx context.Context, req ReadinessProofRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	before := g.ReadinessState()
	if before.Unusable || req.GroupID != g.id || req.Leader != g.nodeID || req.Leader != before.Leader || req.Term == 0 || req.Term != before.Term || !g.matchesReadinessVoters(req) {
		return ErrReadinessRouteChanged
	}
	barrier, err := g.LinearizableRead(ctx)
	if err != nil {
		return err
	}
	if barrier.Index == 0 || barrier.Term != req.Term || !g.matchesReadinessVoters(req) || g.ReadinessState() != before {
		return ErrReadinessRouteChanged
	}
	return ctx.Err()
}

func (g *Group) matchesReadinessVoters(req ReadinessProofRequest) bool {
	st := g.node.Status()
	voters := st.Config.Voters
	if st.RaftState != raft.StateLeader || st.Lead != uint64(req.Leader) || st.Term != req.Term || len(voters[1]) != 0 || len(voters[0]) == 0 || len(voters[0]) != len(req.Voters) {
		return false
	}
	for i, voter := range req.Voters {
		if _, ok := voters[0][uint64(voter)]; !ok || (i > 0 && voter <= req.Voters[i-1]) {
			return false
		}
	}
	return true
}
