package service

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	runtime "github.com/myceldb/mycel/internal/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const InferenceAttemptReconcilerModuleName = "inference-attempt-reconciler"

type InferenceAttemptReconcilerConfig struct {
	Enabled   bool
	Interval  time.Duration
	BatchSize int
	Now       func() time.Time
}

type InferenceAttemptReconciler struct {
	mu        sync.Mutex
	config    InferenceAttemptReconcilerConfig
	inference *Module
	logger    *slog.Logger
	cancel    context.CancelFunc
	done      chan struct{}
	started   time.Time
	lastErr   string
}

func NewInferenceAttemptReconciler(config InferenceAttemptReconcilerConfig, inference *Module) *InferenceAttemptReconciler {
	if config.Interval <= 0 {
		config.Interval = 5 * time.Second
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 100
	}
	if config.Now == nil {
		config.Now = func() time.Time { return time.Now().UTC() }
	}
	return &InferenceAttemptReconciler{config: config, inference: inference}
}

func (r *InferenceAttemptReconciler) Name() string { return InferenceAttemptReconcilerModuleName }

func (r *InferenceAttemptReconciler) Init(_ context.Context, host runtime.Host) runtime.InitResult {
	if host != nil {
		r.logger = host.Log()
	}
	if r.inference == nil {
		return runtime.Abort(InferenceAttemptReconcilerModuleName, "dependencies", "inference attempt reconciler dependency is incomplete", errors.New("inference module is required"))
	}
	return runtime.OK(InferenceAttemptReconcilerModuleName)
}

func (r *InferenceAttemptReconciler) Start(parent context.Context) error {
	if !r.config.Enabled {
		return nil
	}
	r.mu.Lock()
	if r.cancel != nil {
		r.mu.Unlock()
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	r.cancel = cancel
	r.done = make(chan struct{})
	r.started = time.Now().UTC()
	done := r.done
	r.mu.Unlock()
	go r.loop(ctx, done)
	return nil
}

func (r *InferenceAttemptReconciler) Stop(ctx context.Context) error {
	r.mu.Lock()
	cancel := r.cancel
	done := r.done
	r.cancel = nil
	r.done = nil
	r.mu.Unlock()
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

func (r *InferenceAttemptReconciler) Status(_ context.Context) runtime.ServiceStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := "disabled"
	if r.config.Enabled {
		state = "stopped"
	}
	if r.cancel != nil {
		state = "running"
	}
	return runtime.ServiceStatus{Name: InferenceAttemptReconcilerModuleName, State: state, Started: r.cancel != nil, StartedAt: r.started, LastError: r.lastErr}
}

func (r *InferenceAttemptReconciler) RunOnce(ctx context.Context) (int, error) {
	if !r.config.Enabled || !r.inference.isLocalInferenceControlLeader() {
		return 0, nil
	}
	return r.inference.ReconcileInferenceAttempts(ctx, r.config.Now().UTC(), r.config.BatchSize)
}

func (r *InferenceAttemptReconciler) loop(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	r.runAndRecord(ctx)
	ticker := time.NewTicker(r.config.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.runAndRecord(ctx)
		}
	}
}

func (r *InferenceAttemptReconciler) runAndRecord(ctx context.Context) {
	_, err := r.RunOnce(ctx)
	r.mu.Lock()
	if err != nil && !errors.Is(err, context.Canceled) && !expectedInferenceAttemptReconcilerStandbyError(err) {
		r.lastErr = err.Error()
	} else {
		r.lastErr = ""
	}
	r.mu.Unlock()
	if err != nil && !errors.Is(err, context.Canceled) && !expectedInferenceAttemptReconcilerStandbyError(err) && r.logger != nil {
		r.logger.Warn("inference attempt reconciliation pass failed", "error", err)
	}
}

func (m *Module) isLocalInferenceControlLeader() bool {
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups == nil {
		return true
	}
	for _, group := range groups.Status() {
		if group.GroupID == consensus.SystemGroupID {
			return !group.ApplyFailure && group.Leader != 0 && group.Leader == group.NodeID
		}
	}
	return false
}

func expectedInferenceAttemptReconcilerStandbyError(err error) bool {
	switch status.Code(err) {
	case codes.Aborted, codes.Unavailable:
		return true
	default:
		return false
	}
}
