// Package readiness evaluates a daemon's ability to route its full core graph
// workload. It is not an admission gate for traffic or a restart safety check.
package readiness

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/myceldb/mycel/internal/clustering"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/model"
)

const (
	StatusReady    = "ready"
	StatusDegraded = "degraded"
	StatusUnknown  = "unknown"

	ReasonStarting      = "DAEMON_NOT_READY"
	ReasonQuiesced      = "INGRESS_QUIESCED"
	ReasonMetadata      = "CLUSTER_METADATA_NOT_READY"
	ReasonGroupMissing  = "RAFT_GROUP_NOT_STARTED"
	ReasonApplyFailure  = "RAFT_GROUP_UNUSABLE"
	ReasonNoLeader      = "RAFT_GROUP_NO_KNOWN_LEADER"
	ReasonRoute         = "RAFT_GROUP_ROUTE_UNAVAILABLE"
	ReasonNoEvidence    = "QUORUM_EVIDENCE_MISSING"
	ReasonStaleEvidence = "QUORUM_EVIDENCE_STALE"
	ReasonProbeFailed   = "QUORUM_PROBE_FAILED"

	refreshInterval = time.Second
	probeTimeout    = 750 * time.Millisecond
	maxEvidenceAge  = 5 * time.Second
	probeWorkers    = 8
)

type Snapshot struct {
	Status         string
	Ready          bool
	Reason         string
	BlockingGroups []Blocker
}

type Blocker struct {
	GroupID        consensus.GroupID
	PartitionID    *uint32
	Reason         string
	KnownLeader    consensus.NodeID
	PlacedReplicas []consensus.NodeID
	ObservationAge *time.Duration
}

type RemoteVerify func(context.Context, string, consensus.ReadinessProofRequest) error

type route struct {
	request   consensus.ReadinessProofRequest
	partition *uint32
	local     *consensus.Group
	state     consensus.ReadinessState
	addr      string
	blocker   string
}

func (r route) matches(other route) bool {
	return r.request.ClusterID == other.request.ClusterID && r.request.GroupID == other.request.GroupID &&
		r.local == other.local && r.state == other.state && r.addr == other.addr && slices.Equal(r.request.Voters, other.request.Voters)
}

type evidence struct {
	route   route
	started time.Time
	failed  bool
}

type Monitor struct {
	plan   func() (string, []route)
	verify func(context.Context, route) error
	now    func() time.Time
	mu     sync.RWMutex
	proofs map[consensus.GroupID]evidence
}

// New uses committed system metadata for placement and the existing graph
// routing addresses. Today a node without a local copy of a partition can't
// route that partition; it must not report full-workload readiness.
func New(manager *clustering.Manager, groups *consensus.MultiGroup, addrs []string, acceptingWrites func() bool, remote RemoteVerify) *Monitor {
	addrs = slices.Clone(addrs)
	return &Monitor{
		now: time.Now, proofs: make(map[consensus.GroupID]evidence),
		plan: func() (string, []route) {
			id, reason := workloadScope(manager, groups, acceptingWrites)
			if reason != "" || id == "" {
				return reason, nil
			}
			meta := manager.SystemMetadata()
			if meta.ClusterID != id || meta.PartitionCount <= 0 || uint64(meta.PartitionCount) > uint64(^uint32(0)) || len(meta.Nodes) == 0 {
				return ReasonMetadata, nil
			}
			return "", routes(groups, meta, addrs)
		},
		verify: func(ctx context.Context, r route) error {
			if r.state != r.local.ReadinessState() {
				return consensus.ErrReadinessRouteChanged
			}
			if r.addr == "" {
				return r.local.VerifyReadiness(ctx, r.request)
			}
			if remote == nil {
				return errors.New("raft readiness backend unavailable")
			}
			return remote(ctx, r.addr, r.request)
		},
	}
}

// VerifyLocal is used by the authenticated cluster backend. It does not proxy
// another leader, and deliberately checks local ingress without requiring
// the leader's own cached whole-workload result (which would cause a cycle).
func VerifyLocal(ctx context.Context, manager *clustering.Manager, groups *consensus.MultiGroup, acceptingWrites func() bool, req consensus.ReadinessProofRequest) error {
	id, reason := workloadScope(manager, groups, acceptingWrites)
	if reason != "" || id == "" || id != req.ClusterID || groups.NodeID() != req.Leader {
		return consensus.ErrReadinessRouteChanged
	}
	group, ok := groups.Group(req.GroupID)
	if !ok || group == nil {
		return consensus.ErrReadinessRouteChanged
	}
	if err := group.VerifyReadiness(ctx, req); err != nil {
		return err
	}
	if after, reason := workloadScope(manager, groups, acceptingWrites); reason != "" || after != id {
		return consensus.ErrReadinessRouteChanged
	}
	return nil
}

func workloadScope(manager *clustering.Manager, groups *consensus.MultiGroup, acceptingWrites func() bool) (clusterID, blocker string) {
	if manager == nil {
		return "", ReasonStarting
	}
	if !acceptingWrites() {
		return "", ReasonQuiesced
	}
	r := manager.Readiness()
	if groups == nil && !manager.RaftRuntimeConfigured() {
		state := manager.State()
		if (state != model.NodeStateStandalone && (state != model.NodeStateClustered || !manager.IsAdmitted())) || !r.ClientReady || len(r.ReadinessBlockers) != 0 {
			return "", ReasonStarting
		}
		return "", ""
	}
	if !r.MetadataApplied || !r.MetadataValidated || !manager.IsAdmitted() || r.AuthoritativeClusterID == "" || r.AuthoritativeClusterID != r.LocalClusterID {
		return "", ReasonMetadata
	}
	if !r.PartitionGroupsStarted || groups == nil {
		return "", ReasonGroupMissing
	}
	if !r.ClientReady || len(r.ReadinessBlockers) != 0 {
		return "", ReasonStarting
	}
	return r.AuthoritativeClusterID, ""
}

func routes(groups *consensus.MultiGroup, meta consensus.SystemMetadata, addrs []string) []route {
	systemVoters := make([]consensus.NodeID, 0, len(meta.Nodes))
	for _, node := range meta.Nodes {
		systemVoters = append(systemVoters, consensus.NodeID(node.RaftNodeID))
	}
	slices.Sort(systemVoters)
	out := make([]route, 0, meta.PartitionCount+1)
	out = append(out, newRoute(groups, meta.ClusterID, consensus.SystemGroupID, nil, systemVoters, addrs))
	for p := uint32(0); p < uint32(meta.PartitionCount); p++ {
		pid := p
		voters := systemVoters
		if placed := meta.Placement[p].ReplicaNodeIDs; len(placed) > 0 {
			voters = make([]consensus.NodeID, 0, len(placed))
			for _, node := range placed {
				voters = append(voters, consensus.NodeID(meta.Nodes[node].RaftNodeID))
			}
			slices.Sort(voters)
		}
		out = append(out, newRoute(groups, meta.ClusterID, consensus.PartitionGroupID(p), &pid, voters, addrs))
	}
	return out
}

func newRoute(groups *consensus.MultiGroup, clusterID string, gid consensus.GroupID, partition *uint32, voters []consensus.NodeID, addrs []string) route {
	r := route{request: consensus.ReadinessProofRequest{ClusterID: clusterID, GroupID: gid, Voters: voters}, partition: partition}
	if len(voters) == 0 || voters[0] == 0 || !slices.Contains(voters, groups.NodeID()) {
		r.blocker = ReasonRoute
		return r
	}
	g, ok := groups.Group(gid)
	if !ok || g == nil {
		r.blocker = ReasonGroupMissing
		return r
	}
	r.local, r.state = g, g.ReadinessState()
	r.request.Leader, r.request.Term = r.state.Leader, r.state.Term
	switch {
	case r.state.Unusable:
		r.blocker = ReasonApplyFailure
	case r.state.Leader == 0:
		r.blocker = ReasonNoLeader
	case r.state.Term == 0 || !slices.Contains(voters, r.state.Leader):
		r.blocker = ReasonRoute
	case r.state.Leader != groups.NodeID():
		if r.state.Leader > consensus.NodeID(len(addrs)) || addrs[r.state.Leader-1] == "" {
			r.blocker = ReasonRoute
		} else {
			r.addr = addrs[r.state.Leader-1]
		}
	}
	return r
}

// Run has one owner for the lifetime of the daemon server. HTTP and admin gRPC
// calls only read in-memory views and cannot start extra verification work.
func (m *Monitor) Run(ctx context.Context) {
	for ctx.Err() == nil {
		m.refresh(ctx)
		timer := time.NewTimer(refreshInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (m *Monitor) refresh(ctx context.Context) {
	_, routes := m.plan()
	jobs := make(chan route)
	var workers sync.WaitGroup
	for range min(probeWorkers, len(routes)) {
		workers.Go(func() {
			for r := range jobs {
				started := m.now()
				probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
				err := m.verify(probeCtx, r)
				failed := err != nil || probeCtx.Err() != nil
				cancel()
				m.mu.Lock()
				m.proofs[r.request.GroupID] = evidence{route: r, started: started, failed: failed}
				m.mu.Unlock()
			}
		})
	}
	defer func() { close(jobs); workers.Wait() }()
	for _, r := range routes {
		if r.blocker != "" {
			m.mu.Lock()
			delete(m.proofs, r.request.GroupID)
			m.mu.Unlock()
			continue
		}
		if ctx.Err() != nil {
			return
		}
		select {
		case <-ctx.Done():
			return
		case jobs <- r:
		}
	}
}

func (m *Monitor) Snapshot() Snapshot {
	if m == nil {
		return Snapshot{Status: StatusUnknown, Reason: ReasonStarting}
	}
	reason, routes := m.plan()
	if reason != "" {
		return Snapshot{Status: StatusDegraded, Reason: reason}
	}
	out := Snapshot{Status: StatusReady, Ready: true}
	m.mu.RLock()
	defer m.mu.RUnlock()
	now := m.now()
	for _, r := range routes {
		b := Blocker{GroupID: r.request.GroupID, PartitionID: r.partition, KnownLeader: r.request.Leader, PlacedReplicas: r.request.Voters, Reason: r.blocker}
		if b.Reason == "" {
			proof, ok := m.proofs[r.request.GroupID]
			if !ok || !r.matches(proof.route) {
				b.Reason = ReasonNoEvidence
			} else {
				age := now.Sub(proof.started)
				b.ObservationAge = &age
				switch {
				case age < 0 || age >= maxEvidenceAge:
					b.Reason = ReasonStaleEvidence
				case proof.failed:
					b.Reason = ReasonProbeFailed
				}
			}
		}
		if b.Reason == "" {
			continue
		}
		out.Ready = false
		out.BlockingGroups = append(out.BlockingGroups, b)
		if r.blocker != "" && out.Status != StatusDegraded {
			out.Status, out.Reason = StatusDegraded, b.Reason
		} else if out.Status == StatusReady {
			out.Status, out.Reason = StatusUnknown, b.Reason
		}
	}
	return out
}
