package admin

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/myceldb/mycel/internal/clustering/backend"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/daemon/auth"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
)

func TestIssue479MaintenanceLROFailover(t *testing.T) {
	var leader atomic.Uint32
	leader.Store(3)
	var term atomic.Uint64
	term.Store(1)
	block := make(chan struct{})
	indexes := &maintenanceTestIndexes{}
	services := make([]*AdminRetrievalMaintenanceService, 3)
	indexWorkers := make([]*maintenanceTestWorker, 3)
	schemaWorkers := make([]*maintenanceTestWorker, 3)
	for i := range services {
		indexWorkers[i], schemaWorkers[i] = &maintenanceTestWorker{wait: block}, &maintenanceTestWorker{wait: block}
		services[i] = newMaintenanceTestService(t, indexes, indexWorkers[i], schemaWorkers[i], &maintenanceTestSpaces{})
	}
	for i := range services {
		local := consensus.NodeID(i + 1)
		services[i].leaderForwarding = &indexControlPlaneRaft{
			configuredLocal: local,
			resolve: func(string) (indexControlPlaneRoute, error) {
				target := consensus.NodeID(leader.Load())
				return indexControlPlaneRoute{clusterID: "cluster-a", local: local, leader: target, term: term.Load(), addr: strconv.Itoa(int(target))}, nil
			},
			validateSession: func(context.Context, auth.Principal) error { return nil },
			forward: func(ctx context.Context, addr string, input backend.ForwardClientRequestInput) (backend.ForwardClientRequestResult, error) {
				target, err := strconv.Atoi(addr)
				if err != nil || target < 1 || target > len(services) {
					return backend.ForwardClientRequestResult{}, context.Canceled
				}
				response, err := services[target-1].HandleForwardedClientRequest(ctx, backend.ForwardedClientRequest{
					ClusterID: input.ClusterID, Operation: input.Operation, SessionID: input.SessionID,
					TransactionID: input.TransactionID, RequesterNode: input.RequesterNode,
					TargetNode: input.TargetNode, Principal: input.Principal, PayloadType: input.PayloadType,
					Payload: input.Payload, RequestID: input.RequestID,
				})
				if err != nil {
					return backend.ForwardClientRequestResult{}, err
				}
				return backend.ForwardClientRequestResult{PayloadType: response.PayloadType, Payload: response.Payload}, nil
			},
		}
	}

	ctx := maintenanceTestContext()
	request := &adminv1.StartRetrievalReconciliationRequest{Scope: maintenanceTestScope(), IdempotencyKey: "issue-479-failover"}
	started, err := services[0].StartRetrievalReconciliation(ctx, request)
	if err != nil {
		t.Fatalf("start through follower: %v", err)
	}
	operationID := started.GetOperation().GetOperationId()
	if operationID == "" {
		t.Fatal("start returned an empty operation ID")
	}
	waitForMaintenanceCalls(t, indexWorkers[2])
	got, err := services[1].GetRetrievalMaintenanceOperation(ctx, &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operationID})
	if err != nil || got.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_RUNNING {
		t.Fatalf("stable-leader get through follower: operation=%v err=%v", got.GetOperation(), err)
	}
	listed, err := services[0].ListRetrievalMaintenanceOperations(ctx, &adminv1.ListRetrievalMaintenanceOperationsRequest{Scope: maintenanceTestScope()})
	if err != nil || len(listed.GetOperations()) != 1 || listed.GetOperations()[0].GetOperationId() != operationID {
		t.Fatalf("cluster-visible list through follower: operations=%v err=%v", listed.GetOperations(), err)
	}

	leader.Store(1)
	term.Store(2)
	got, err = services[1].GetRetrievalMaintenanceOperation(ctx, &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operationID})
	if err != nil {
		t.Fatalf("get after leader change: %v", err)
	}
	if got.GetOperation().GetOperationId() != operationID || got.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_FAILED || got.GetOperation().GetTerminalError().GetReason() != "MAINTENANCE_LEADER_CHANGED" {
		t.Fatalf("leader change did not fence the old attempt: %+v", got.GetOperation())
	}

	restarted, err := services[1].StartRetrievalReconciliation(ctx, request)
	if err != nil {
		t.Fatalf("same-key start after leader change: %v", err)
	}
	if restarted.GetOperation().GetOperationId() != operationID || restarted.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_FAILED {
		t.Fatalf("same-key start did not return the durable operation: %+v", restarted.GetOperation())
	}
	if indexWorkers[0].count() != 0 {
		t.Fatalf("same idempotency identity launched another worker on the new leader: calls=%d", indexWorkers[0].count())
	}
	retried, err := services[1].RetryRetrievalMaintenanceOperation(ctx, &adminv1.RetryRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operationID})
	if err != nil || retried.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_RUNNING {
		t.Fatalf("explicit retry after fencing: operation=%v err=%v", retried.GetOperation(), err)
	}
	waitForMaintenanceCalls(t, indexWorkers[0])
	duplicateRetry, err := services[1].RetryRetrievalMaintenanceOperation(ctx, &adminv1.RetryRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operationID})
	if err != nil || duplicateRetry.GetOperation().GetOperationId() != operationID || indexWorkers[0].count() != 1 {
		t.Fatalf("retry replay launched duplicate work: operation=%v calls=%d err=%v", duplicateRetry.GetOperation(), indexWorkers[0].count(), err)
	}
	close(block)
	waitForMaintenanceCalls(t, indexWorkers[0], schemaWorkers[0], indexWorkers[2], schemaWorkers[2])
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		current, getErr := services[1].GetRetrievalMaintenanceOperation(ctx, &adminv1.GetRetrievalMaintenanceOperationRequest{Scope: maintenanceTestScope(), OperationId: operationID})
		if getErr != nil {
			t.Fatal(getErr)
		}
		if current.GetOperation().GetState() == commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
			stored, _, readErr := indexes.GetMaintenanceOperation(ctx, indexservice.Scope{SpaceID: "space-1", DomainID: "domain-1"}, indexmodel.OperationID(operationID), 0)
			if readErr != nil || stored.Attempt != 2 || stored.State != indexmodel.MaintenanceOperationSucceeded {
				t.Fatalf("stale attempt changed retry generation: stored=%+v err=%v", stored, readErr)
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("explicit retry did not reach a durable terminal state")
}

func waitForMaintenanceCalls(t *testing.T, workers ...*maintenanceTestWorker) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ready := true
		for _, worker := range workers {
			if worker.count() == 0 {
				ready = false
				break
			}
		}
		if ready {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("maintenance workers did not start")
}
