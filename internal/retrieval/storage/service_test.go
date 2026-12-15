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

type recordingExecutor struct {
	action    Action
	execution chan Execution
	err       error
}

func (e *recordingExecutor) Supports(action Action) bool { return action == e.action }
func (e *recordingExecutor) Execute(_ context.Context, execution Execution) error {
	if e.execution != nil {
		e.execution <- execution
	}
	return e.err
}

type recordingBackupVerifier struct {
	verification BackupVerification
	calls        int
	err          error
}

func (v *recordingBackupVerifier) VerifyBackup(_ context.Context, verification BackupVerification) error {
	v.calls++
	v.verification = verification
	return v.err
}

type recordingQuiescenceLease struct {
	released chan struct{}
	err      error
}

func (l *recordingQuiescenceLease) Release(context.Context) error {
	if l.released != nil {
		select {
		case <-l.released:
		default:
			close(l.released)
		}
	}
	return l.err
}

type recordingQuiescenceVerifier struct {
	requirement QuiescenceRequirement
	calls       int
	lease       QuiescenceLease
	err         error
	onAcquire   func()
}

func (v *recordingQuiescenceVerifier) AcquireDomainQuiescence(_ context.Context, requirement QuiescenceRequirement) (QuiescenceLease, error) {
	v.calls++
	v.requirement = requirement
	if v.onAcquire != nil {
		v.onAcquire()
	}
	return v.lease, v.err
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

func TestDestructiveSafetyGatesRebindExactPlanAndHoldQuiescenceThroughExecution(t *testing.T) {
	scope := Scope{SpaceID: "space", DomainID: "domain"}
	digest := sha256.Sum256([]byte("authoritative-inventory"))
	inspector := &mutableInspector{inspection: Inspection{Scope: scope, Revision: 19, InventoryDigest: digest, Items: []InventoryItem{{ItemID: "authoritative-vector", Scope: scope, Classification: ClassificationAuthoritative, Kind: ItemKindAuthoritativeVectorSegment, State: ItemStateHealthy}}}}
	executor := &recordingExecutor{action: ActionResetAuthoritativeEmbeddings, execution: make(chan Execution, 1)}
	backup := &recordingBackupVerifier{}
	lease := &recordingQuiescenceLease{released: make(chan struct{})}
	quiescence := &recordingQuiescenceVerifier{lease: lease}
	service, err := NewService(ServiceOptions{Inspector: inspector, Executor: executor, BackupVerifier: backup, Quiescence: quiescence, PlanTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := service.Plan(context.Background(), scope, ActionResetAuthoritativeEmbeddings, digest, nil)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := service.Apply(context.Background(), ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, VerifiedBackupSetID: "backup-set-1", IdempotencyKey: "request-1"})
	if err != nil {
		t.Fatal(err)
	}
	if operation.PlanID != plan.PlanID || operation.PlanDigest != plan.PlanDigest || operation.InventoryDigest != plan.InventoryDigest || operation.VerifiedBackupSetID != "backup-set-1" {
		t.Fatalf("operation binding = %+v", operation)
	}
	select {
	case execution := <-executor.execution:
		if execution.PlanID != plan.PlanID || execution.PlanDigest != plan.PlanDigest || execution.InventoryDigest != plan.InventoryDigest || execution.Scope != scope || execution.BaseRevision != 19 || execution.VerifiedBackupSetID != "backup-set-1" || len(execution.SelectedItemIDs) != 1 || execution.SelectedItemIDs[0] != "authoritative-vector" {
			t.Fatalf("execution binding = %+v", execution)
		}
	case <-time.After(time.Second):
		t.Fatal("destructive executor did not run")
	}
	if backup.calls != 1 || backup.verification.PlanID != plan.PlanID || backup.verification.PlanDigest != plan.PlanDigest || backup.verification.InventoryDigest != plan.InventoryDigest || backup.verification.Scope != scope || backup.verification.BaseRevision != 19 || backup.verification.BackupSetID != "backup-set-1" {
		t.Fatalf("backup verification = %+v calls=%d", backup.verification, backup.calls)
	}
	if quiescence.calls != 1 || quiescence.requirement.PlanID != plan.PlanID || quiescence.requirement.PlanDigest != plan.PlanDigest || quiescence.requirement.InventoryDigest != plan.InventoryDigest || quiescence.requirement.Scope != scope || quiescence.requirement.BaseRevision != 19 {
		t.Fatalf("quiescence requirement = %+v calls=%d", quiescence.requirement, quiescence.calls)
	}
	select {
	case <-lease.released:
	case <-time.After(time.Second):
		t.Fatal("quiescence lease was not released after execution")
	}
}

func TestDestructiveSafetyGatesFailClosedAndReinspectAfterQuiescence(t *testing.T) {
	tests := []struct {
		name        string
		backupErr   error
		quiesceErr  error
		mutate      bool
		wantReason  string
		wantBackup  int
		wantQuiesce int
	}{
		{name: "backup", backupErr: errors.New("injected backup failure"), wantReason: ReasonStorageBackupRequired, wantBackup: 1},
		{name: "quiescence", quiesceErr: errors.New("injected quiescence failure"), wantReason: ReasonStorageQuiescenceRequired, wantBackup: 1, wantQuiesce: 1},
		{name: "post-gate-reinspection", mutate: true, wantReason: ReasonStoragePlanStale, wantBackup: 1, wantQuiesce: 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			scope := Scope{SpaceID: "space", DomainID: "domain"}
			digest := sha256.Sum256([]byte("authoritative-inventory"))
			inspector := &mutableInspector{inspection: Inspection{Scope: scope, Revision: 19, InventoryDigest: digest, Items: []InventoryItem{{ItemID: "authoritative-vector", Scope: scope, Classification: ClassificationAuthoritative, Kind: ItemKindAuthoritativeVectorSegment, State: ItemStateHealthy}}}}
			executor := &recordingExecutor{action: ActionResetAuthoritativeEmbeddings, execution: make(chan Execution, 1)}
			backup := &recordingBackupVerifier{err: test.backupErr}
			lease := &recordingQuiescenceLease{released: make(chan struct{})}
			quiescence := &recordingQuiescenceVerifier{lease: lease, err: test.quiesceErr}
			if test.mutate {
				quiescence.onAcquire = func() { inspector.setRevision(20) }
			}
			service, err := NewService(ServiceOptions{Inspector: inspector, Executor: executor, BackupVerifier: backup, Quiescence: quiescence, PlanTTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			plan, err := service.Plan(context.Background(), scope, ActionResetAuthoritativeEmbeddings, digest, nil)
			if err != nil {
				t.Fatal(err)
			}
			_, err = service.Apply(context.Background(), ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, VerifiedBackupSetID: "backup-set-1", IdempotencyKey: "request-1"})
			if reason(err) != test.wantReason {
				t.Fatalf("Apply() error = %v, reason=%q want %q", err, reason(err), test.wantReason)
			}
			if backup.calls != test.wantBackup || quiescence.calls != test.wantQuiesce {
				t.Fatalf("gate calls backup=%d quiescence=%d", backup.calls, quiescence.calls)
			}
			select {
			case execution := <-executor.execution:
				t.Fatalf("executor ran after safety gate failure: %+v", execution)
			default:
			}
			if test.mutate || test.quiesceErr != nil {
				select {
				case <-lease.released:
				default:
					t.Fatal("quiescence lease was not released after safety gate failure")
				}
			}
		})
	}
}

func TestQuiescenceReleaseFailureFailsOperation(t *testing.T) {
	scope := Scope{SpaceID: "space", DomainID: "domain"}
	digest := sha256.Sum256([]byte("authoritative-inventory"))
	inspector := &mutableInspector{inspection: Inspection{Scope: scope, Revision: 19, InventoryDigest: digest, Items: []InventoryItem{{ItemID: "authoritative-vector", Scope: scope, Classification: ClassificationAuthoritative, Kind: ItemKindAuthoritativeVectorSegment, State: ItemStateHealthy}}}}
	executor := &recordingExecutor{action: ActionResetAuthoritativeEmbeddings, execution: make(chan Execution, 1)}
	lease := &recordingQuiescenceLease{released: make(chan struct{}), err: errors.New("injected release failure")}
	service, err := NewService(ServiceOptions{Inspector: inspector, Executor: executor, BackupVerifier: &recordingBackupVerifier{}, Quiescence: &recordingQuiescenceVerifier{lease: lease}})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := service.Plan(context.Background(), scope, ActionResetAuthoritativeEmbeddings, digest, nil)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := service.Apply(context.Background(), ApplyInput{PrincipalID: "principal", Scope: scope, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, ConfirmationToken: plan.ConfirmationToken, VerifiedBackupSetID: "backup-set-1", IdempotencyKey: "request-1"})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-executor.execution:
	case <-time.After(time.Second):
		t.Fatal("executor did not run")
	}
	terminal, err := service.WaitForSequence(context.Background(), scope, operation.OperationID, operation.EventSequence)
	if err != nil {
		t.Fatal(err)
	}
	if terminal.State != OperationStateFailed || terminal.TerminalReason != "STORAGE_ACTION_FAILED" {
		t.Fatalf("terminal operation = %+v", terminal)
	}
	select {
	case <-lease.released:
	default:
		t.Fatal("failing quiescence lease was not released")
	}
}

func TestStoragePlanDryRunDoesNotInvokeSafetyGatesOrExecutor(t *testing.T) {
	scope := Scope{SpaceID: "space", DomainID: "domain"}
	digest := sha256.Sum256([]byte("authoritative-inventory"))
	inspector := &mutableInspector{inspection: Inspection{Scope: scope, Revision: 19, InventoryDigest: digest, Items: []InventoryItem{{ItemID: "authoritative-vector", Scope: scope, Classification: ClassificationAuthoritative, Kind: ItemKindAuthoritativeVectorSegment, State: ItemStateHealthy}}}}
	executor := &recordingExecutor{action: ActionResetAuthoritativeEmbeddings, execution: make(chan Execution, 1)}
	backup := &recordingBackupVerifier{}
	quiescence := &recordingQuiescenceVerifier{lease: &recordingQuiescenceLease{}}
	service, err := NewService(ServiceOptions{Inspector: inspector, Executor: executor, BackupVerifier: backup, Quiescence: quiescence})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := service.Plan(context.Background(), scope, ActionResetAuthoritativeEmbeddings, digest, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Applicable || !plan.Requirements.VerifiedBackup || !plan.Requirements.DomainQuiescence {
		t.Fatalf("unexpected dry-run plan: %+v", plan)
	}
	if backup.calls != 0 || quiescence.calls != 0 {
		t.Fatalf("dry-run invoked safety gates: backup=%d quiescence=%d", backup.calls, quiescence.calls)
	}
	select {
	case execution := <-executor.execution:
		t.Fatalf("dry-run invoked executor: %+v", execution)
	default:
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
