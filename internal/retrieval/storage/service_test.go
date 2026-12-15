package storage

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type mutableInspector struct {
	mu         sync.Mutex
	inspection Inspection
}

func (i *mutableInspector) Inspect(context.Context, Scope) (Inspection, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := i.inspection
	out.Items = append([]InventoryItem(nil), out.Items...)
	return out, nil
}

func (i *mutableInspector) setRevision(revision uint64) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.inspection.Revision = revision
	i.inspection.InventoryDigest = sha256.Sum256([]byte{byte(revision)})
}

type blockingExecutor struct {
	started   chan struct{}
	execution chan Execution
}

func (e *blockingExecutor) Supports(action Action) bool { return action == ActionRebuildDerived }
func (e *blockingExecutor) Execute(ctx context.Context, execution Execution) error {
	if e.execution != nil {
		e.execution <- execution
	}
	close(e.started)
	<-ctx.Done()
	return ctx.Err()
}

func newStorageTestService(t *testing.T, executor Executor) (*Service, *mutableInspector, Scope) {
	t.Helper()
	scope := Scope{SpaceID: "space", DomainID: "domain"}
	digest := sha256.Sum256([]byte("inventory"))
	inspector := &mutableInspector{inspection: Inspection{Scope: scope, Revision: 7, InventoryDigest: digest, Items: []InventoryItem{{ItemID: "derived", Scope: scope, Classification: ClassificationRebuildableDerived, Kind: ItemKindLexicalGeneration, State: ItemStateHealthy, Regenerable: true}}}}
	service, err := NewService(ServiceOptions{Inspector: inspector, Executor: executor, PlanTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	return service, inspector, scope
}

func TestValidatePlanApplyIsDigestBoundAndIdempotent(t *testing.T) {
	service, inspector, scope := newStorageTestService(t, nil)
	plan, err := service.Plan(context.Background(), scope, ActionValidate, inspector.inspection.InventoryDigest, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Applicable || len(plan.ConfirmationToken) == 0 || plan.PlanDigest == ([32]byte{}) {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	input := ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, IdempotencyKey: "request-1"}
	first, err := service.Apply(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.Apply(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if first.OperationID != second.OperationID || first.State != OperationStateSucceeded {
		t.Fatalf("unexpected idempotent operation: first=%+v second=%+v", first, second)
	}
}

func TestApplyRejectsInvalidConfirmationAndStaleInventory(t *testing.T) {
	service, inspector, scope := newStorageTestService(t, nil)
	plan, err := service.Plan(context.Background(), scope, ActionValidate, inspector.inspection.InventoryDigest, nil)
	if err != nil {
		t.Fatal(err)
	}
	input := ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: []byte("wrong"), IdempotencyKey: "request-1"}
	if _, err := service.Apply(context.Background(), input); reason(err) != ReasonStorageConfirmationRequired {
		t.Fatalf("expected confirmation failure, got %v", err)
	}
	inspector.setRevision(8)
	input.ConfirmationToken = plan.ConfirmationToken
	if _, err := service.Apply(context.Background(), input); reason(err) != ReasonStoragePlanStale {
		t.Fatalf("expected stale plan failure, got %v", err)
	}
}

func TestUnsupportedMutationPlanIsNotApplicable(t *testing.T) {
	service, inspector, scope := newStorageTestService(t, nil)
	plan, err := service.Plan(context.Background(), scope, ActionRebuildDerived, inspector.inspection.InventoryDigest, nil)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Applicable || len(plan.Diagnostics) == 0 {
		t.Fatalf("unsafe mutation plan became applicable: %+v", plan)
	}
	_, err = service.Apply(context.Background(), ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, IdempotencyKey: "request-1"})
	if reason(err) != ReasonStorageActionUnsupported {
		t.Fatalf("expected unsupported action failure, got %v", err)
	}
}

func TestCancellableOperationPublishesMonotonicState(t *testing.T) {
	executor := &blockingExecutor{started: make(chan struct{}), execution: make(chan Execution, 1)}
	service, inspector, scope := newStorageTestService(t, executor)
	plan, err := service.Plan(context.Background(), scope, ActionRebuildDerived, inspector.inspection.InventoryDigest, nil)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := service.Apply(context.Background(), ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, IdempotencyKey: "request-1"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case execution := <-executor.execution:
		if len(execution.SelectedItems) != 1 || execution.SelectedItems[0].ItemID != "derived" {
			t.Fatalf("executor selected items = %+v", execution.SelectedItems)
		}
	case <-time.After(time.Second):
		t.Fatal("executor did not receive selected inventory")
	}
	select {
	case <-executor.started:
	case <-time.After(time.Second):
		t.Fatal("executor did not start")
	}
	cancelled, err := service.Cancel(scope, operation.OperationID)
	if err != nil {
		t.Fatal(err)
	}
	if cancelled.State != OperationStateCancelled || cancelled.EventSequence <= operation.EventSequence {
		t.Fatalf("unexpected cancelled operation: %+v", cancelled)
	}
	watched, err := service.WaitForSequence(context.Background(), scope, operation.OperationID, operation.EventSequence)
	if err != nil {
		t.Fatal(err)
	}
	if watched.State != OperationStateCancelled {
		t.Fatalf("unexpected watched operation: %+v", watched)
	}
}

func TestOperationStateSurvivesRestartAndHashesIdempotency(t *testing.T) {
	path := filepath.Join(t.TempDir(), "control", "operations.json")
	store, err := NewFileStateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	service, inspector, scope := newStorageTestService(t, nil)
	service.stateStore = store
	plan, err := service.Plan(context.Background(), scope, ActionValidate, inspector.inspection.InventoryDigest, nil)
	if err != nil {
		t.Fatal(err)
	}
	input := ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, IdempotencyKey: "sensitive-idempotency-value"}
	created, err := service.Apply(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), input.IdempotencyKey) || strings.Contains(string(raw), base64.StdEncoding.EncodeToString(plan.ConfirmationToken)) {
		t.Fatalf("durable operation state exposed caller identity or confirmation token: %s", raw)
	}
	restarted, err := NewService(ServiceOptions{Inspector: inspector, StateStore: store, PlanTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	loaded, err := restarted.Get(scope, created.OperationID)
	if err != nil || loaded.State != OperationStateSucceeded {
		t.Fatalf("loaded operation=%+v err=%v", loaded, err)
	}
	replayed, err := restarted.Apply(context.Background(), input)
	if err != nil || replayed.OperationID != created.OperationID {
		t.Fatalf("replayed operation=%+v err=%v", replayed, err)
	}
}

func TestRestartRetainsInterruptedOperationAsTerminalFailure(t *testing.T) {
	path := filepath.Join(t.TempDir(), "operations.json")
	store, err := NewFileStateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	scope := Scope{SpaceID: "space", DomainID: "domain"}
	created := time.Now().UTC().Add(-time.Minute)
	if err := store.Save(StateSnapshot{Operations: []Operation{{OperationID: "operation-1", Scope: scope, Action: ActionRebuildDerived, State: OperationStateRunning, Cancellable: true, EventSequence: 4, CreateTime: created, UpdateTime: created}}, Idempotency: map[string]StateIdempotencyRecord{}}); err != nil {
		t.Fatal(err)
	}
	inspector := &mutableInspector{inspection: Inspection{Scope: scope, Revision: 1, InventoryDigest: sha256.Sum256([]byte("inventory"))}}
	service, err := NewService(ServiceOptions{Inspector: inspector, StateStore: store})
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := service.Get(scope, "operation-1")
	if err != nil {
		t.Fatal(err)
	}
	if recovered.State != OperationStateFailed || recovered.Cancellable || recovered.EventSequence != 5 || recovered.TerminalReason != "DAEMON_RESTARTED" {
		t.Fatalf("unexpected recovered operation: %+v", recovered)
	}
}

func reason(err error) string {
	var serviceErr *ServiceError
	if errors.As(err, &serviceErr) {
		return serviceErr.Reason
	}
	return ""
}
