package service

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func createDynamicBackfillAction(t *testing.T, manager *SchemaManager, domain graphmodel.Domain) (DomainCatalogScope, schemamodel.SchemaBackfillAction) {
	t.Helper()
	ctx := context.Background()
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  body?: string")); err != nil {
		t.Fatal(err)
	}
	source := "schema \"Fixture\" version \"2\" mode strict domain " + domain.ID.String() + "\nnode Document {\n  body?: string\n  summary?: string promote properties.summary backfill\n}"
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, source, &base)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Applicable {
		t.Fatalf("plan diagnostics=%+v %+v %+v", plan.DependencyDiagnostics, plan.AmbiguityDiagnostics, plan.DestructiveChangeDiagnostics)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "create-dynamic-backfill"); err != nil {
		t.Fatal(err)
	}
	scope := DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}
	actions, err := manager.ListSchemaBackfillActions(ctx, scope, schemamodel.SchemaBackfillPending)
	if err != nil || len(actions) != 1 {
		t.Fatalf("backfills=%+v err=%v", actions, err)
	}
	return scope, actions[0]
}

func TestSchemaBackfillLeaseExpiresAndFencesStaleWorker(t *testing.T) {
	ctx := context.Background()
	manager, _, domain := newAuthoritativeSchemaManager(t)
	now := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	manager.now = func() time.Time { return now }
	scope, action := createDynamicBackfillAction(t, manager, domain)
	first, err := manager.AcquireSchemaBackfillAction(ctx, AcquireSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: "worker-a", LeaseDuration: 10 * time.Second, IdempotencyKey: "lease-a"})
	if err != nil {
		t.Fatal(err)
	}
	if first.LeaseGeneration != 1 || first.LeaseOwner != "worker-a" || first.AttemptCount != 1 {
		t.Fatalf("first lease=%+v", first)
	}
	if _, err := manager.AcquireSchemaBackfillAction(ctx, AcquireSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: "worker-b", LeaseDuration: 10 * time.Second, IdempotencyKey: "lease-b-early"}); status.Code(err) != codes.Aborted {
		t.Fatalf("early competing lease error=%v, want ABORTED", err)
	}
	now = now.Add(11 * time.Second)
	second, err := manager.AcquireSchemaBackfillAction(ctx, AcquireSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: "worker-b", LeaseDuration: 10 * time.Second, IdempotencyKey: "lease-b-reclaim"})
	if err != nil {
		t.Fatal(err)
	}
	if second.LeaseGeneration != 2 || second.LeaseOwner != "worker-b" || second.AttemptCount != 2 {
		t.Fatalf("reclaimed lease=%+v", second)
	}
	if _, err := manager.CheckpointSchemaBackfillAction(ctx, CheckpointSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: "worker-a", ExpectedLeaseGeneration: first.LeaseGeneration, LeaseDuration: 10 * time.Second, Checkpoint: "stale", IdempotencyKey: "stale-checkpoint"}); status.Code(err) != codes.Aborted {
		t.Fatalf("stale checkpoint error=%v, want ABORTED", err)
	}
	completed, err := manager.CompleteSchemaBackfillAction(ctx, FinishSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: "worker-b", ExpectedLeaseGeneration: second.LeaseGeneration, Checkpoint: "done", ProcessedCount: 7, IdempotencyKey: "complete-b"})
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != schemamodel.SchemaBackfillComplete || completed.LeaseOwner != "" || !completed.LeaseExpireTime.IsZero() || completed.ProcessedCount != 7 {
		t.Fatalf("completed=%+v", completed)
	}
	replayed, err := manager.CompleteSchemaBackfillAction(ctx, FinishSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: "worker-b", ExpectedLeaseGeneration: second.LeaseGeneration, Checkpoint: "done", ProcessedCount: 7, IdempotencyKey: "complete-b"})
	if err != nil || replayed.UpdateRevision != completed.UpdateRevision || replayed.State != schemamodel.SchemaBackfillComplete {
		t.Fatalf("completion replay=%+v err=%v", replayed, err)
	}
}

type fixedSchemaBackfillScopes struct {
	scopes []DomainCatalogScope
}

func (f fixedSchemaBackfillScopes) ListSchemaBackfillScopes(context.Context) ([]DomainCatalogScope, error) {
	return append([]DomainCatalogScope(nil), f.scopes...), nil
}

type allowSchemaBackfillLeader struct{}

func (allowSchemaBackfillLeader) RequireSchemaBackfillLeader(context.Context, DomainCatalogScope) error {
	return nil
}

type switchingSchemaBackfillLeader struct {
	allowed atomic.Bool
}

func (g *switchingSchemaBackfillLeader) RequireSchemaBackfillLeader(context.Context, DomainCatalogScope) error {
	if !g.allowed.Load() {
		return status.Error(codes.Unavailable, "schema backfill partition leadership changed")
	}
	return nil
}

type sequenceSchemaBackfillExecutor struct {
	results        []SchemaBackfillExecutionResult
	calls          int
	leaseDurations []time.Duration
}

func (e *sequenceSchemaBackfillExecutor) CanExecuteSchemaBackfill(action schemamodel.SchemaBackfillAction) bool {
	return action.Kind == schemamodel.SchemaBackfillDynamicField
}

func (e *sequenceSchemaBackfillExecutor) ExecuteSchemaBackfill(_ context.Context, input SchemaBackfillExecutionInput) (SchemaBackfillExecutionResult, error) {
	e.leaseDurations = append(e.leaseDurations, input.LeaseDuration)
	result := e.results[e.calls]
	e.calls++
	return result, nil
}

type blockingSchemaBackfillExecutor struct {
	started chan struct{}
	release chan struct{}
}

type domainSchemaTransactionAuthority interface {
	ReadDomainSchemaTransaction(context.Context, string, graphmodel.DomainID) (schemamodel.DomainSchema, uint64, uint64, error)
	CommitDomainSchemaTransaction(context.Context, string, schemamodel.DomainSchema, bool, uint64, *uint64, string) (uint64, error)
}

type revisionFencedSchemaBackfillExecutor struct {
	authority domainSchemaTransactionAuthority
	scope     DomainCatalogScope
	serialize bool
}

func (e *revisionFencedSchemaBackfillExecutor) CanExecuteSchemaBackfill(action schemamodel.SchemaBackfillAction) bool {
	return action.Kind == schemamodel.SchemaBackfillDynamicField
}

func (e *revisionFencedSchemaBackfillExecutor) ExecuteSchemaBackfill(ctx context.Context, input SchemaBackfillExecutionInput) (SchemaBackfillExecutionResult, error) {
	mutate := func() error {
		value, revision, _, err := e.authority.ReadDomainSchemaTransaction(ctx, e.scope.SpaceID, e.scope.DomainID)
		if err != nil {
			return err
		}
		timer := time.NewTimer(2 * time.Second)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		value.Catalog.Revision = revision + 1
		_, err = e.authority.CommitDomainSchemaTransaction(ctx, e.scope.SpaceID, value, false, revision, nil, "backfill-domain-mutation")
		return err
	}
	var err error
	if e.serialize && input.WithLeaseMutation != nil {
		err = input.WithLeaseMutation(ctx, mutate)
	} else {
		err = mutate()
	}
	return SchemaBackfillExecutionResult{Checkpoint: "done", ProcessedDelta: 1, Complete: true}, err
}

func (e *blockingSchemaBackfillExecutor) CanExecuteSchemaBackfill(action schemamodel.SchemaBackfillAction) bool {
	return action.Kind == schemamodel.SchemaBackfillDynamicField
}

func (e *blockingSchemaBackfillExecutor) ExecuteSchemaBackfill(ctx context.Context, _ SchemaBackfillExecutionInput) (SchemaBackfillExecutionResult, error) {
	close(e.started)
	select {
	case <-ctx.Done():
		return SchemaBackfillExecutionResult{}, ctx.Err()
	case <-e.release:
		return SchemaBackfillExecutionResult{Checkpoint: "done", Complete: true}, nil
	}
}

func TestSchemaBackfillWorkerHeartbeatsLongRunningBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	manager, _, domain := newAuthoritativeSchemaManager(t)
	scope, action := createDynamicBackfillAction(t, manager, domain)
	executor := &blockingSchemaBackfillExecutor{started: make(chan struct{}), release: make(chan struct{})}
	worker := NewSchemaBackfillWorker(SchemaBackfillWorkerConfig{Enabled: true, WorkerID: "worker-a", LeaseDuration: 5 * time.Second, RetryDelay: time.Minute, BatchSize: 10}, manager, fixedSchemaBackfillScopes{scopes: []DomainCatalogScope{scope}}, allowSchemaBackfillLeader{}, executor)
	done := make(chan error, 1)
	go func() { done <- worker.RunOnce(ctx) }()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-executor.started:
	}
	initial, err := manager.GetSchemaBackfillAction(ctx, scope, action.ID)
	if err != nil {
		t.Fatal(err)
	}
	var renewed schemamodel.SchemaBackfillAction
	for !renewed.LeaseExpireTime.After(initial.LeaseExpireTime) {
		select {
		case <-ctx.Done():
			t.Fatalf("lease was not renewed: initial=%+v last=%+v", initial, renewed)
		case <-time.After(20 * time.Millisecond):
		}
		renewed, err = manager.GetSchemaBackfillAction(ctx, scope, action.ID)
		if err != nil {
			t.Fatal(err)
		}
	}
	if renewed.LeaseGeneration != initial.LeaseGeneration {
		t.Fatalf("initial lease=%+v renewed=%+v", initial, renewed)
	}
	close(executor.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	completed, err := manager.GetSchemaBackfillAction(ctx, scope, action.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != schemamodel.SchemaBackfillComplete {
		t.Fatalf("completed=%+v", completed)
	}
}

func TestSchemaBackfillWorkerHeartbeatRevisionRaceRequiresSerialization(t *testing.T) {
	for _, test := range []struct {
		name      string
		serialize bool
		wantState schemamodel.SchemaBackfillState
	}{
		{name: "unserialized transaction aborts", wantState: schemamodel.SchemaBackfillFailed},
		{name: "serialized transaction completes", serialize: true, wantState: schemamodel.SchemaBackfillComplete},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			manager, graphs, domain := newAuthoritativeSchemaManager(t)
			scope, action := createDynamicBackfillAction(t, manager, domain)
			executor := &revisionFencedSchemaBackfillExecutor{authority: graphs, scope: scope, serialize: test.serialize}
			worker := NewSchemaBackfillWorker(SchemaBackfillWorkerConfig{Enabled: true, WorkerID: "worker-a", LeaseDuration: 5 * time.Second, RetryDelay: time.Minute, BatchSize: 1}, manager, fixedSchemaBackfillScopes{scopes: []DomainCatalogScope{scope}}, allowSchemaBackfillLeader{}, executor)
			runErr := worker.RunOnce(ctx)
			if test.serialize && runErr != nil {
				t.Fatalf("serialized backfill mutation failed: %v", runErr)
			}
			if !test.serialize && status.Code(runErr) != codes.Aborted {
				t.Fatalf("unserialized backfill error=%v, want ABORTED", runErr)
			}
			completed, err := manager.GetSchemaBackfillAction(ctx, scope, action.ID)
			if err != nil {
				t.Fatal(err)
			}
			if completed.State != test.wantState || (test.serialize && completed.ProcessedCount != 1) {
				t.Fatalf("action state=%s processed=%d, want state=%s", completed.State, completed.ProcessedCount, test.wantState)
			}
		})
	}
}

func TestSchemaBackfillWorkerDoesNotCheckpointAfterLeadershipLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	manager, _, domain := newAuthoritativeSchemaManager(t)
	scope, action := createDynamicBackfillAction(t, manager, domain)
	executor := &blockingSchemaBackfillExecutor{started: make(chan struct{}), release: make(chan struct{})}
	leaders := &switchingSchemaBackfillLeader{}
	leaders.allowed.Store(true)
	worker := NewSchemaBackfillWorker(SchemaBackfillWorkerConfig{Enabled: true, WorkerID: "worker-a", LeaseDuration: 5 * time.Second, RetryDelay: time.Minute, BatchSize: 10}, manager, fixedSchemaBackfillScopes{scopes: []DomainCatalogScope{scope}}, leaders, executor)
	done := make(chan error, 1)
	go func() { done <- worker.RunOnce(ctx) }()
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-executor.started:
	}
	leaders.allowed.Store(false)
	close(executor.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	leased, err := manager.GetSchemaBackfillAction(ctx, scope, action.ID)
	if err != nil {
		t.Fatal(err)
	}
	if leased.State != schemamodel.SchemaBackfillRunning || leased.LeaseOwner != "worker-a" || leased.Checkpoint != "" {
		t.Fatalf("leadership-lost action=%+v", leased)
	}
}

func TestSchemaBackfillWorkerPassesConfiguredLeaseDuration(t *testing.T) {
	ctx := context.Background()
	manager, _, domain := newAuthoritativeSchemaManager(t)
	scope, _ := createDynamicBackfillAction(t, manager, domain)
	configuredLease := 47 * time.Second
	executor := &sequenceSchemaBackfillExecutor{results: []SchemaBackfillExecutionResult{{Checkpoint: "done", Complete: true}}}
	worker := NewSchemaBackfillWorker(SchemaBackfillWorkerConfig{Enabled: true, WorkerID: "worker-a", LeaseDuration: configuredLease, RetryDelay: time.Minute, BatchSize: 10}, manager, fixedSchemaBackfillScopes{scopes: []DomainCatalogScope{scope}}, allowSchemaBackfillLeader{}, executor)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(executor.leaseDurations) != 1 || executor.leaseDurations[0] != configuredLease {
		t.Fatalf("executor lease durations=%v, want [%s]", executor.leaseDurations, configuredLease)
	}
}

func TestSchemaBackfillWorkerCheckpointsAndCompletesLeasedWork(t *testing.T) {
	ctx := context.Background()
	manager, _, domain := newAuthoritativeSchemaManager(t)
	scope, action := createDynamicBackfillAction(t, manager, domain)
	executor := &sequenceSchemaBackfillExecutor{results: []SchemaBackfillExecutionResult{{Checkpoint: "page-1", ProcessedDelta: 3}, {Checkpoint: "done", ProcessedDelta: 2, Complete: true}}}
	worker := NewSchemaBackfillWorker(SchemaBackfillWorkerConfig{Enabled: true, WorkerID: "worker-a", LeaseDuration: time.Minute, RetryDelay: time.Minute, BatchSize: 10}, manager, fixedSchemaBackfillScopes{scopes: []DomainCatalogScope{scope}}, allowSchemaBackfillLeader{}, executor)
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	progress, err := manager.GetSchemaBackfillAction(ctx, scope, action.ID)
	if err != nil {
		t.Fatal(err)
	}
	if progress.State != schemamodel.SchemaBackfillRunning || progress.Checkpoint != "page-1" || progress.ProcessedCount != 3 || progress.LeaseOwner != "worker-a" {
		t.Fatalf("progress=%+v", progress)
	}
	if err := worker.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	completed, err := manager.GetSchemaBackfillAction(ctx, scope, action.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != schemamodel.SchemaBackfillComplete || completed.Checkpoint != "done" || completed.ProcessedCount != 5 || completed.LeaseOwner != "" || executor.calls != 2 {
		t.Fatalf("completed=%+v calls=%d", completed, executor.calls)
	}
}
