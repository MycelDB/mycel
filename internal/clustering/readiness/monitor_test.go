package readiness

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
)

func TestSnapshotRequiresFreshEvidenceForEveryGroup(t *testing.T) {
	now := time.Unix(1, 0)
	pid := uint32(0)
	partition := consensus.PartitionGroupID(pid)
	voters := []consensus.NodeID{1, 2, 3}
	routes := []route{
		{request: consensus.ReadinessProofRequest{GroupID: consensus.SystemGroupID, Voters: voters}},
		{request: consensus.ReadinessProofRequest{GroupID: partition, Voters: voters}, partition: &pid, state: consensus.ReadinessState{Leader: 2, Term: 3}},
	}
	blockPartition := true
	m := &Monitor{
		plan: func() (string, []route) { return "", routes },
		now:  func() time.Time { return now }, proofs: make(map[consensus.GroupID]evidence),
		verify: func(_ context.Context, r route) error {
			if r.request.GroupID == partition && blockPartition {
				return errors.New("unavailable")
			}
			return nil
		},
	}
	if s := m.Snapshot(); s.Ready || s.Reason != ReasonNoEvidence || len(s.BlockingGroups) != 2 {
		t.Fatalf("initial snapshot = %+v", s)
	}
	m.refresh(t.Context())
	if s := m.Snapshot(); s.Ready || s.Status != StatusUnknown || s.Reason != ReasonProbeFailed || len(s.BlockingGroups) != 1 || *s.BlockingGroups[0].PartitionID != 0 || s.BlockingGroups[0].ObservationAge == nil {
		t.Fatalf("partial failure snapshot = %+v", s)
	}
	blockPartition = false
	m.refresh(t.Context())
	if s := m.Snapshot(); !s.Ready || s.Status != StatusReady || len(s.BlockingGroups) != 0 {
		t.Fatalf("recovered snapshot = %+v", s)
	}
	before := routes[1]
	for _, mutate := range []func(*route){
		func(r *route) { r.state.Term++ },
		func(r *route) { r.state.Leader++ },
		func(r *route) { r.state.Generation++ },
		func(r *route) { r.request.Voters = []consensus.NodeID{1, 2} },
		func(r *route) { r.request.ClusterID = "other" },
		func(r *route) { r.addr = "different" },
	} {
		mutate(&routes[1])
		if s := m.Snapshot(); s.Ready || s.Reason != ReasonNoEvidence || len(s.BlockingGroups) != 1 {
			t.Fatalf("changed route reused proof: %+v", s)
		}
		routes[1] = before
	}
	now = now.Add(maxEvidenceAge)
	if s := m.Snapshot(); s.Ready || s.Reason != ReasonStaleEvidence || len(s.BlockingGroups) != 2 {
		t.Fatalf("expired snapshot = %+v", s)
	}
	routes[1].blocker = ReasonNoLeader
	if s := m.Snapshot(); s.Ready || s.Status != StatusDegraded || s.Reason != ReasonNoLeader {
		t.Fatalf("known blocker must not be hidden by missing evidence: %+v", s)
	}
}

func TestMonitorStopsDuringQuorumProbe(t *testing.T) {
	entered := make(chan struct{})
	m := &Monitor{
		plan: func() (string, []route) { return "", []route{{}} }, now: time.Now,
		proofs: make(map[consensus.GroupID]evidence),
		verify: func(ctx context.Context, _ route) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); m.Run(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("probe never entered")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("probe not canceled")
	}
}
