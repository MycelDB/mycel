package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	runtime "github.com/myceldb/mycel/internal/runtime"
	schema "github.com/myceldb/mycel/internal/schema/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const SchemaBackfillWorkerModuleName = "schema-backfill-worker"

var errSchemaBackfillLeadershipLost = errors.New("schema backfill leadership changed")

type SchemaBackfillWorkerConfig struct {
	Enabled       bool
	Interval      time.Duration
	LeaseDuration time.Duration
	RetryDelay    time.Duration
	BatchSize     int
	WorkerID      string
}

type SchemaBackfillScopeLister interface {
	ListSchemaBackfillScopes(context.Context) ([]DomainCatalogScope, error)
}

type SchemaBackfillLeaderGate interface {
	RequireSchemaBackfillLeader(context.Context, DomainCatalogScope) error
}

type SchemaBackfillExecutionInput struct {
	Scope         DomainCatalogScope
	Schema        schema.DomainSchema
	Action        schema.SchemaBackfillAction
	LeaseDuration time.Duration
	BatchSize     int
	// WithLeaseMutation serializes executor writes against lease heartbeats in
	// the same authoritative consistency-domain catalog.
	WithLeaseMutation func(context.Context, func() error) error
}

type SchemaBackfillExecutionResult struct {
	Checkpoint     string
	ProcessedDelta uint64
	FailedDelta    uint64
	Complete       bool
	Diagnostic     string
}

type SchemaBackfillExecutor interface {
	CanExecuteSchemaBackfill(schema.SchemaBackfillAction) bool
	ExecuteSchemaBackfill(context.Context, SchemaBackfillExecutionInput) (SchemaBackfillExecutionResult, error)
}

type schemaBackfillManager interface {
	ListSchemaBackfillActions(context.Context, DomainCatalogScope, ...schema.SchemaBackfillState) ([]schema.SchemaBackfillAction, error)
	EnsureEmbeddingBackfillAction(context.Context, DomainCatalogScope, string, string) (schema.SchemaBackfillAction, error)
	AcquireSchemaBackfillAction(context.Context, AcquireSchemaBackfillInput) (schema.SchemaBackfillAction, error)
	HeartbeatSchemaBackfillAction(context.Context, HeartbeatSchemaBackfillInput) (schema.SchemaBackfillAction, error)
	CheckpointSchemaBackfillAction(context.Context, CheckpointSchemaBackfillInput) (schema.SchemaBackfillAction, error)
	CompleteSchemaBackfillAction(context.Context, FinishSchemaBackfillInput) (schema.SchemaBackfillAction, error)
	FailSchemaBackfillAction(context.Context, FinishSchemaBackfillInput) (schema.SchemaBackfillAction, error)
	GetDomainSchema(context.Context, graph.DomainID) (schema.DomainSchema, error)
}

type SchemaBackfillContextProvider func(context.Context) context.Context

type SchemaBackfillWorker struct {
	mu              sync.Mutex
	runMu           sync.Mutex
	config          SchemaBackfillWorkerConfig
	manager         schemaBackfillManager
	scopes          SchemaBackfillScopeLister
	leaders         SchemaBackfillLeaderGate
	executor        SchemaBackfillExecutor
	logger          *slog.Logger
	contextProvider SchemaBackfillContextProvider
	cancel          context.CancelFunc
	done            chan struct{}
	started         time.Time
	lastRun         time.Time
	lastErr         string
}

func NewSchemaBackfillWorker(config SchemaBackfillWorkerConfig, manager schemaBackfillManager, scopes SchemaBackfillScopeLister, leaders SchemaBackfillLeaderGate, executor SchemaBackfillExecutor) *SchemaBackfillWorker {
	return &SchemaBackfillWorker{config: normalizeSchemaBackfillWorkerConfig(config), manager: manager, scopes: scopes, leaders: leaders, executor: executor}
}

func (w *SchemaBackfillWorker) Name() string { return SchemaBackfillWorkerModuleName }

// WithContextProvider supplies authenticated context for autonomous worker
// passes. Explicit maintenance calls retain their caller context.
func (w *SchemaBackfillWorker) WithContextProvider(provider SchemaBackfillContextProvider) *SchemaBackfillWorker {
	w.mu.Lock()
	w.contextProvider = provider
	w.mu.Unlock()
	return w
}

func (w *SchemaBackfillWorker) Init(_ context.Context, host runtime.Host) runtime.InitResult {
	if host != nil {
		w.logger = host.Log()
		if strings.TrimSpace(w.config.WorkerID) == "" {
			if identity, ok := host.(runtime.LocalRouteIdentityProvider); ok {
				w.config.WorkerID = strings.TrimSpace(identity.LocalRouteIdentity().NodeID)
			}
		}
	}
	if strings.TrimSpace(w.config.WorkerID) == "" {
		w.config.WorkerID = "local"
	}
	if w.manager == nil || w.scopes == nil || w.leaders == nil || w.executor == nil {
		return runtime.Abort(SchemaBackfillWorkerModuleName, "dependencies", "schema backfill worker dependencies are incomplete", errors.New("manager, scope lister, leader gate, and executor are required"))
	}
	return runtime.OK(SchemaBackfillWorkerModuleName)
}

func (w *SchemaBackfillWorker) Start(parent context.Context) error {
	if !w.config.Enabled {
		return nil
	}
	w.mu.Lock()
	if w.cancel != nil {
		w.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	w.cancel = cancel
	w.done = make(chan struct{})
	w.started = time.Now().UTC()
	done := w.done
	w.mu.Unlock()
	go w.loop(ctx, done)
	return nil
}

func (w *SchemaBackfillWorker) Stop(ctx context.Context) error {
	w.mu.Lock()
	cancel := w.cancel
	done := w.done
	w.cancel = nil
	w.done = nil
	w.mu.Unlock()
	if cancel == nil || done == nil {
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *SchemaBackfillWorker) Status(_ context.Context) runtime.ServiceStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	state := "disabled"
	if w.config.Enabled {
		state = "stopped"
	}
	if w.cancel != nil {
		state = "running"
	}
	return runtime.ServiceStatus{Name: SchemaBackfillWorkerModuleName, State: state, Started: w.cancel != nil, StartedAt: w.started, LastError: w.lastErr}
}

func (w *SchemaBackfillWorker) loop(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	w.runAndRecord(ctx)
	ticker := time.NewTicker(w.config.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			w.runAndRecord(ctx)
		}
	}
}

func (w *SchemaBackfillWorker) runAndRecord(ctx context.Context) {
	w.mu.Lock()
	provider := w.contextProvider
	w.mu.Unlock()
	if provider != nil {
		ctx = provider(ctx)
	}
	err := w.RunOnce(ctx)
	w.mu.Lock()
	w.lastRun = time.Now().UTC()
	if err != nil && !errors.Is(err, context.Canceled) {
		w.lastErr = err.Error()
	} else {
		w.lastErr = ""
	}
	w.mu.Unlock()
	if err != nil && !errors.Is(err, context.Canceled) && w.logger != nil {
		w.logger.Warn("schema backfill worker pass failed", "error", err)
	}
}

// RunDomain performs one leader-fenced backfill pass for exactly one
// authorized domain. Explicit maintenance APIs use it to avoid triggering work
// in unrelated scopes.
func (w *SchemaBackfillWorker) RunDomain(ctx context.Context, spaceID, domainID string) error {
	w.runMu.Lock()
	defer w.runMu.Unlock()
	return w.runExplicit(ctx, spaceID, domainID, "")
}

// RunEmbeddingDefinition performs one pass restricted to actions for one
// immutable embedding-definition version.
func (w *SchemaBackfillWorker) RunEmbeddingDefinition(ctx context.Context, spaceID, domainID, definitionVersionID string) error {
	w.runMu.Lock()
	defer w.runMu.Unlock()
	if !w.config.Enabled {
		return nil
	}
	definitionVersionID = strings.TrimSpace(definitionVersionID)
	if definitionVersionID == "" {
		return fmt.Errorf("embedding definition version is required")
	}
	for {
		if err := w.runExplicit(ctx, spaceID, domainID, definitionVersionID); err != nil {
			return err
		}
		complete, err := w.embeddingDefinitionBackfillComplete(ctx, spaceID, domainID, definitionVersionID)
		if err != nil || complete {
			return err
		}
		timer := time.NewTimer(w.config.Interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (w *SchemaBackfillWorker) embeddingDefinitionBackfillComplete(ctx context.Context, spaceID, domainID, definitionVersionID string) (bool, error) {
	parsedDomainID, err := uuid.Parse(strings.TrimSpace(domainID))
	if strings.TrimSpace(spaceID) == "" || err != nil {
		return false, fmt.Errorf("schema backfill scope is invalid")
	}
	actions, err := w.manager.ListSchemaBackfillActions(ctx, DomainCatalogScope{SpaceID: strings.TrimSpace(spaceID), DomainID: parsedDomainID}, schema.SchemaBackfillPending, schema.SchemaBackfillFailed, schema.SchemaBackfillRunning)
	if err != nil {
		return false, err
	}
	for _, action := range actions {
		if strings.TrimSpace(action.DefinitionVersionID) == definitionVersionID {
			return false, nil
		}
	}
	return true, nil
}

func (w *SchemaBackfillWorker) runExplicit(ctx context.Context, spaceID, domainID, definitionVersionID string) error {
	if !w.config.Enabled {
		return nil
	}
	spaceID, domainID = strings.TrimSpace(spaceID), strings.TrimSpace(domainID)
	parsedDomainID, err := uuid.Parse(domainID)
	if spaceID == "" || err != nil {
		return fmt.Errorf("schema backfill scope is invalid")
	}
	scope := DomainCatalogScope{SpaceID: spaceID, DomainID: parsedDomainID}
	if err := w.leaders.RequireSchemaBackfillLeader(ctx, scope); err != nil {
		return err
	}
	return w.runScopeMatching(ctx, scope, definitionVersionID)
}

func (w *SchemaBackfillWorker) RunOnce(ctx context.Context) error {
	w.runMu.Lock()
	defer w.runMu.Unlock()
	return w.runOnce(ctx)
}

func (w *SchemaBackfillWorker) runOnce(ctx context.Context) error {
	if !w.config.Enabled {
		return nil
	}
	scopes, err := w.scopes.ListSchemaBackfillScopes(ctx)
	if err != nil {
		return err
	}
	sort.Slice(scopes, func(i, j int) bool {
		if scopes[i].SpaceID != scopes[j].SpaceID {
			return scopes[i].SpaceID < scopes[j].SpaceID
		}
		return scopes[i].DomainID.String() < scopes[j].DomainID.String()
	})
	var joined error
	for _, scope := range scopes {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.leaders.RequireSchemaBackfillLeader(ctx, scope); err != nil {
			if !expectedSchemaBackfillStandbyError(err) {
				joined = errors.Join(joined, err)
			}
			continue
		}
		if err := w.runScope(ctx, scope); err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func (w *SchemaBackfillWorker) runScope(ctx context.Context, scope DomainCatalogScope) error {
	return w.runScopeMatching(ctx, scope, "")
}

func (w *SchemaBackfillWorker) runScopeMatching(ctx context.Context, scope DomainCatalogScope, definitionVersionID string) error {
	if reconciler, ok := w.executor.(interface {
		ReconcileEmbeddingBackfills(context.Context, DomainCatalogScope, schema.DomainSchema, string) error
	}); ok {
		value, schemaErr := w.manager.GetDomainSchema(ctx, scope.DomainID)
		if schemaErr != nil && !errors.Is(schemaErr, schema.ErrNotFound) {
			return schemaErr
		}
		if schemaErr == nil {
			if err := reconciler.ReconcileEmbeddingBackfills(ctx, scope, value, definitionVersionID); err != nil {
				return err
			}
		}
	}
	actions, err := w.manager.ListSchemaBackfillActions(ctx, scope, schema.SchemaBackfillPending, schema.SchemaBackfillFailed, schema.SchemaBackfillRunning)
	if err != nil {
		return err
	}
	var joined error
	for _, action := range actions {
		if definitionVersionID != "" && strings.TrimSpace(action.DefinitionVersionID) != definitionVersionID {
			continue
		}
		if !w.executor.CanExecuteSchemaBackfill(action) {
			continue
		}
		leased, ready, err := w.ensureLease(ctx, scope, action)
		if err != nil {
			if status.Code(err) != codes.Aborted && status.Code(err) != codes.FailedPrecondition {
				joined = errors.Join(joined, err)
			}
			continue
		}
		if !ready {
			continue
		}
		if err := w.leaders.RequireSchemaBackfillLeader(ctx, scope); err != nil {
			if !expectedSchemaBackfillStandbyError(err) {
				joined = errors.Join(joined, err)
			}
			continue
		}
		value, err := w.manager.GetDomainSchema(ctx, scope.DomainID)
		if err != nil {
			joined = errors.Join(joined, w.fail(ctx, scope, leased, SchemaBackfillExecutionResult{}, err))
			continue
		}
		result, executeErr := w.executeWithHeartbeat(ctx, scope, value, leased)
		if errors.Is(executeErr, errSchemaBackfillLeadershipLost) {
			continue
		}
		if err := w.leaders.RequireSchemaBackfillLeader(ctx, scope); err != nil {
			if !expectedSchemaBackfillStandbyError(err) {
				joined = errors.Join(joined, err)
			}
			continue
		}
		if executeErr != nil {
			joined = errors.Join(joined, w.fail(ctx, scope, leased, result, executeErr))
			continue
		}
		processed := leased.ProcessedCount + result.ProcessedDelta
		failed := leased.FailedCount + result.FailedDelta
		if result.Complete {
			_, err = w.manager.CompleteSchemaBackfillAction(ctx, FinishSchemaBackfillInput{Scope: scope, ID: leased.ID, WorkerID: w.config.WorkerID, ExpectedLeaseGeneration: leased.LeaseGeneration, Checkpoint: result.Checkpoint, ProcessedCount: processed, FailedCount: failed, Diagnostic: result.Diagnostic, IdempotencyKey: w.finishIdentity(leased, "complete", result)})
		} else {
			_, err = w.manager.CheckpointSchemaBackfillAction(ctx, CheckpointSchemaBackfillInput{Scope: scope, ID: leased.ID, WorkerID: w.config.WorkerID, ExpectedLeaseGeneration: leased.LeaseGeneration, LeaseDuration: w.config.LeaseDuration, Checkpoint: result.Checkpoint, ProcessedCount: processed, FailedCount: failed, Diagnostic: result.Diagnostic, IdempotencyKey: w.finishIdentity(leased, "checkpoint", result)})
		}
		if err != nil {
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func (w *SchemaBackfillWorker) executeWithHeartbeat(ctx context.Context, scope DomainCatalogScope, value schema.DomainSchema, leased schema.SchemaBackfillAction) (SchemaBackfillExecutionResult, error) {
	type outcome struct {
		result SchemaBackfillExecutionResult
		err    error
	}
	executeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// Heartbeats and managed embedding writes share the graph domain revision.
	// Serialize their read/commit windows to prevent a healthy worker from
	// invalidating its own optimistic transaction; each operation still checks
	// the lease, leadership, and source preconditions before committing.
	leaseMutation := make(chan struct{}, 1)
	withLeaseMutation := func(operationCtx context.Context, operation func() error) error {
		if operation == nil {
			return errors.New("schema backfill lease mutation is required")
		}
		select {
		case leaseMutation <- struct{}{}:
			defer func() { <-leaseMutation }()
			if err := operationCtx.Err(); err != nil {
				return err
			}
			return operation()
		case <-operationCtx.Done():
			return operationCtx.Err()
		}
	}
	outcomes := make(chan outcome, 1)
	go func() {
		result, err := w.executor.ExecuteSchemaBackfill(executeCtx, SchemaBackfillExecutionInput{Scope: scope, Schema: value, Action: leased, LeaseDuration: w.config.LeaseDuration, BatchSize: w.config.BatchSize, WithLeaseMutation: withLeaseMutation})
		outcomes <- outcome{result: result, err: err}
	}()
	heartbeatInterval := w.config.LeaseDuration / 3
	if heartbeatInterval < time.Second {
		heartbeatInterval = time.Second
	}
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	heartbeat := uint64(0)
	for {
		select {
		case <-ctx.Done():
			cancel()
			result := <-outcomes
			if result.err != nil {
				return result.result, result.err
			}
			return result.result, ctx.Err()
		case result := <-outcomes:
			return result.result, result.err
		case <-ticker.C:
			if err := w.leaders.RequireSchemaBackfillLeader(ctx, scope); err != nil {
				cancel()
				result := <-outcomes
				return result.result, errors.Join(errSchemaBackfillLeadershipLost, err, result.err)
			}
			heartbeat++
			err := withLeaseMutation(ctx, func() error {
				_, heartbeatErr := w.manager.HeartbeatSchemaBackfillAction(ctx, HeartbeatSchemaBackfillInput{Scope: scope, ID: leased.ID, WorkerID: w.config.WorkerID, ExpectedLeaseGeneration: leased.LeaseGeneration, LeaseDuration: w.config.LeaseDuration, IdempotencyKey: strings.Join([]string{"schema-backfill", leased.ID, fmt.Sprintf("%d", leased.LeaseGeneration), fmt.Sprintf("%d", leased.UpdateRevision), "heartbeat", fmt.Sprintf("%d", heartbeat)}, ":")})
				return heartbeatErr
			})
			if err != nil {
				cancel()
				result := <-outcomes
				return result.result, errors.Join(err, result.err)
			}
		}
	}
}

func (w *SchemaBackfillWorker) ensureLease(ctx context.Context, scope DomainCatalogScope, action schema.SchemaBackfillAction) (schema.SchemaBackfillAction, bool, error) {
	now := time.Now().UTC()
	if action.State == schema.SchemaBackfillRunning && action.LeaseOwner == w.config.WorkerID && now.Before(action.LeaseExpireTime) {
		return action, true, nil
	}
	if action.State == schema.SchemaBackfillRunning && now.Before(action.LeaseExpireTime) {
		return action, false, nil
	}
	if action.State == schema.SchemaBackfillFailed && !action.NextAttemptTime.IsZero() && now.Before(action.NextAttemptTime) {
		return action, false, nil
	}
	leased, err := w.manager.AcquireSchemaBackfillAction(ctx, AcquireSchemaBackfillInput{Scope: scope, ID: action.ID, WorkerID: w.config.WorkerID, LeaseDuration: w.config.LeaseDuration, IdempotencyKey: strings.Join([]string{"schema-backfill", action.ID, "lease", fmt.Sprintf("%d", action.LeaseGeneration+1), w.config.WorkerID}, ":")})
	return leased, err == nil, err
}

func (w *SchemaBackfillWorker) fail(ctx context.Context, scope DomainCatalogScope, leased schema.SchemaBackfillAction, result SchemaBackfillExecutionResult, executeErr error) error {
	if result.Checkpoint == "" && leased.Checkpoint != "" {
		result.Checkpoint = leased.Checkpoint
	}
	processed := leased.ProcessedCount + result.ProcessedDelta
	failed := leased.FailedCount + result.FailedDelta
	diagnostic := strings.TrimSpace(result.Diagnostic)
	if diagnostic == "" {
		diagnostic = schemaBackfillDiagnostic(executeErr)
	}
	if len(diagnostic) > 4096 {
		diagnostic = diagnostic[:4096]
	}
	_, err := w.manager.FailSchemaBackfillAction(ctx, FinishSchemaBackfillInput{Scope: scope, ID: leased.ID, WorkerID: w.config.WorkerID, ExpectedLeaseGeneration: leased.LeaseGeneration, Checkpoint: result.Checkpoint, ProcessedCount: processed, FailedCount: failed, Diagnostic: diagnostic, RetryDelay: w.config.RetryDelay, IdempotencyKey: w.finishIdentity(leased, "failed", result)})
	if err != nil {
		return errors.Join(executeErr, err)
	}
	return executeErr
}

func (w *SchemaBackfillWorker) finishIdentity(action schema.SchemaBackfillAction, operation string, result SchemaBackfillExecutionResult) string {
	return strings.Join([]string{"schema-backfill", action.ID, fmt.Sprintf("%d", action.LeaseGeneration), operation, catalogDigest(result)}, ":")
}

func normalizeSchemaBackfillWorkerConfig(config SchemaBackfillWorkerConfig) SchemaBackfillWorkerConfig {
	if config.Interval <= 0 {
		config.Interval = 2 * time.Second
	}
	config.LeaseDuration = normalizeSchemaBackfillLease(config.LeaseDuration)
	if config.RetryDelay <= 0 {
		config.RetryDelay = defaultSchemaBackfillRetry
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 100
	}
	if config.BatchSize > 1000 {
		config.BatchSize = 1000
	}
	return config
}

func expectedSchemaBackfillStandbyError(err error) bool {
	switch status.Code(err) {
	case codes.Aborted, codes.FailedPrecondition, codes.Unavailable:
		return true
	default:
		return false
	}
}

func schemaBackfillDiagnostic(err error) string {
	if err == nil {
		return ""
	}
	code := status.Code(err)
	if code == codes.OK || code == codes.Unknown {
		return "schema backfill execution failed"
	}
	return "schema backfill execution failed: " + code.String()
}
