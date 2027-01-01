package app

import (
	"context"
	"testing"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
)

// A disposable cluster verifies that maintenance operation identity and
// terminal state remain visible through follower routing after leader replacement.
func TestIssue479MaintenanceLROFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	cluster := newOutcomeDaemonCluster(t)
	for _, daemon := range cluster {
		daemon.start(t)
	}
	for _, daemon := range cluster {
		daemon.waitReady(t, ctx)
	}
	authContexts := make([]context.Context, len(cluster))
	principals := make([]string, len(cluster))
	for i, daemon := range cluster {
		authContexts[i], principals[i] = loginLexicalCutoverCluster(t, ctx, daemon)
	}
	waitLexicalCutoverStableLeaders(t, ctx, cluster, authContexts)
	leader, err := cluster[0].graphLeader(authContexts[0])
	if err != nil || leader < 1 || leader > len(cluster) {
		t.Fatalf("resolve source-partition leader: leader=%d err=%v", leader, err)
	}
	follower := leader%len(cluster) + 1
	report := provisionLexicalCutoverScope(t, ctx, cluster[follower-1].conn, authContexts[follower-1], principals[follower-1], "issue479-maintenance", nil, nil, nil, "")
	if len(report.Scopes) != 1 {
		t.Fatalf("provisioned scopes=%d", len(report.Scopes))
	}
	scope := &commonv1.ResourceScope{SpaceId: report.Scopes[0].SpaceID, DomainId: report.Scopes[0].DomainID}
	maintenance := adminv1.NewAdminRetrievalMaintenanceServiceClient(cluster[follower-1].conn)
	started, err := maintenance.StartRetrievalReconciliation(authContexts[follower-1], &adminv1.StartRetrievalReconciliationRequest{Scope: scope, IdempotencyKey: "issue479-maintenance-failover"})
	if err != nil {
		t.Fatalf("start through follower %d with leader %d: %v", follower, leader, err)
	}
	operationID := started.GetOperation().GetOperationId()
	if operationID == "" {
		t.Fatal("start returned an empty operation ID")
	}
	before, err := maintenance.GetRetrievalMaintenanceOperation(authContexts[follower-1], &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: scope, OperationId: operationID})
	if err != nil || before.GetOperation().GetOperationId() != operationID {
		t.Fatalf("stable-leader get through follower: operation=%v err=%v", before.GetOperation(), err)
	}
	t.Logf("stable-leader follower start/get passed; operation state=%s", before.GetOperation().GetState())

	cluster[leader-1].stop(t)
	var survivors []*outcomeDaemon
	var survivorAuth []context.Context
	for i, daemon := range cluster {
		if i != leader-1 {
			survivors = append(survivors, daemon)
			survivorAuth = append(survivorAuth, authContexts[i])
		}
	}
	newLeader := waitOutcomeReplacement(t, survivors[0], survivors[1], survivorAuth[0], survivorAuth[1], leader)
	ingress := survivors[0]
	ingressAuth := survivorAuth[0]
	if ingress.id == newLeader {
		ingress, ingressAuth = survivors[1], survivorAuth[1]
	}
	if ingress.id == newLeader {
		t.Fatalf("could not select follower ingress after leader change: new leader=%d", newLeader)
	}
	maintenanceAfterFailover := adminv1.NewAdminRetrievalMaintenanceServiceClient(ingress.conn)
	after, err := maintenanceAfterFailover.GetRetrievalMaintenanceOperation(ingressAuth, &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: scope, OperationId: operationID})
	if err != nil || after.GetOperation().GetOperationId() != operationID {
		t.Fatalf("operation was not visible after leader change %d -> %d: operation=%v err=%v", leader, newLeader, after.GetOperation(), err)
	}
	if state := after.GetOperation().GetState(); state != commonv1.OperationState_OPERATION_STATE_SUCCEEDED && state != commonv1.OperationState_OPERATION_STATE_FAILED {
		t.Fatalf("post-failover operation did not reach a durable terminal state: %s", state)
	}
	listed, err := maintenanceAfterFailover.ListRetrievalMaintenanceOperations(ingressAuth, &adminv1.ListRetrievalMaintenanceOperationsRequest{Scope: scope})
	if err != nil {
		t.Fatalf("list operation after leader change: %v", err)
	}
	found := false
	for _, operation := range listed.GetOperations() {
		if operation.GetOperationId() == operationID {
			if found {
				t.Fatalf("operation %s appeared more than once in post-failover list", operationID)
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("operation %s missing from post-failover list", operationID)
	}
	replayed, err := maintenanceAfterFailover.StartRetrievalReconciliation(ingressAuth, &adminv1.StartRetrievalReconciliationRequest{Scope: scope, IdempotencyKey: "issue479-maintenance-failover"})
	if err != nil || replayed.GetOperation().GetOperationId() != operationID {
		t.Fatalf("same-key start after failover returned operation=%v err=%v", replayed.GetOperation(), err)
	}
	if replayed.GetOperation().GetState() != after.GetOperation().GetState() || replayed.GetOperation().GetLogicalIntentRevision().GetRevision() != after.GetOperation().GetLogicalIntentRevision().GetRevision() {
		t.Fatalf("same-key replay changed durable outcome: after=%v replay=%v", after.GetOperation(), replayed.GetOperation())
	}
}
