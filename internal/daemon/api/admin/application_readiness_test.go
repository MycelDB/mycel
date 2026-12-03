package admin

import (
	"context"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/clustering/readiness"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
)

type clusterReadAuthorizer func(string) bool

func (fn clusterReadAuthorizer) HasCapability(_ context.Context, _, capability string) (bool, error) {
	return fn(capability), nil
}

func TestApplicationReadinessDetailsRequireClusterRead(t *testing.T) {
	mgr := newBootstrapClusterManager(t)
	pid := uint32(0)
	age := 1500 * time.Millisecond
	for _, allowed := range []bool{false, true} {
		var readSnapshot bool
		authz := clusterReadAuthorizer(func(capability string) bool { return allowed && capability == "CAPABILITY_CLUSTER_READ" })
		svc := NewAdminClusterService(mgr, authz).WithApplicationReadiness(func() readiness.Snapshot {
			readSnapshot = true
			return readiness.Snapshot{Status: readiness.StatusUnknown, Reason: readiness.ReasonStaleEvidence,
				BlockingGroups: []readiness.Blocker{{GroupID: consensus.PartitionGroupID(pid), PartitionID: &pid,
					Reason: readiness.ReasonStaleEvidence, KnownLeader: 1, PlacedReplicas: []consensus.NodeID{1, 2, 3}, ObservationAge: &age}}}
		})
		out, err := svc.GetClusterHealth(authenticatedClusterContext(), &adminv1.GetClusterHealthRequest{})
		if err != nil || !out.GetReadiness().GetClientReady() {
			t.Fatalf("legacy response changed: %v %v", out, err)
		}
		if readSnapshot != allowed || (out.GetApplicationReadiness() != nil) != allowed {
			t.Fatalf("allowed=%t: %+v", allowed, out)
		}
		if allowed {
			rows := out.GetApplicationReadiness().GetBlockingGroups()
			if len(rows) != 1 || rows[0].PartitionId == nil || rows[0].GetPartitionId() != pid || rows[0].GetObservationAgeMs() != 1500 || rows[0].GetKnownLeaderNodeId() != 1 || len(rows[0].GetPlacedReplicaNodeIds()) != 3 {
				t.Fatalf("bad readiness details: %v", rows)
			}
		}
	}
}
