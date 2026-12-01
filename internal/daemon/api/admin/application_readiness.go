package admin

import (
	"time"

	"github.com/myceldb/mycel/internal/clustering/readiness"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
)

func applicationReadinessToProto(s readiness.Snapshot) *adminv1.ApplicationReadiness {
	out := &adminv1.ApplicationReadiness{Status: s.Status, Ready: s.Ready, Reason: s.Reason}
	for _, b := range s.BlockingGroups {
		row := &adminv1.ApplicationReadinessBlocker{GroupId: string(b.GroupID), PartitionId: b.PartitionID, Reason: b.Reason, KnownLeaderNodeId: uint64(b.KnownLeader)}
		for _, id := range b.PlacedReplicas {
			row.PlacedReplicaNodeIds = append(row.PlacedReplicaNodeIds, uint64(id))
		}
		if b.ObservationAge != nil {
			ms := uint64(max(0, *b.ObservationAge/time.Millisecond))
			row.ObservationAgeMs = &ms
		}
		out.BlockingGroups = append(out.BlockingGroups, row)
	}
	return out
}
