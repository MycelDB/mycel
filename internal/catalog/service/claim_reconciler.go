package service

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/myceldb/mycel/internal/catalog/model"
	runtime "github.com/myceldb/mycel/internal/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const ClaimReconcilerModuleName = "catalog-claim-reconciler"

type ClaimReconcilerConfig struct {
	Enabled  bool
	Interval time.Duration
}

type UsageClaimRootReader interface {
	ReadUsageClaimRoot(context.Context, model.UsageClaim) (model.LocalClaimTombstone, error)
}

type ClaimReconciler struct {
	mu      sync.Mutex
	config  ClaimReconcilerConfig
	catalog *Module
	roots   UsageClaimRootReader
	logger  *slog.Logger
	cancel  context.CancelFunc
	done    chan struct{}
	started time.Time
	lastErr string
}

func NewClaimReconciler(config ClaimReconcilerConfig, catalog *Module, roots UsageClaimRootReader) *ClaimReconciler {
	if config.Interval <= 0 {
		config.Interval = 5 * time.Second
	}
	return &ClaimReconciler{config: config, catalog: catalog, roots: roots}
}

func (r *ClaimReconciler) Name() string { return ClaimReconcilerModuleName }

func (r *ClaimReconciler) Init(_ context.Context, host runtime.Host) runtime.InitResult {
	if host != nil {
		r.logger = host.Log()
	}
	if r.catalog == nil || r.roots == nil {
		return runtime.Abort(ClaimReconcilerModuleName, "dependencies", "catalog claim reconciler dependencies are incomplete", errors.New("catalog and claim root reader are required"))
	}
	return runtime.OK(ClaimReconcilerModuleName)
}

func (r *ClaimReconciler) Start(parent context.Context) error {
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

func (r *ClaimReconciler) Stop(ctx context.Context) error {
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

func (r *ClaimReconciler) Status(_ context.Context) runtime.ServiceStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	state := "disabled"
	if r.config.Enabled {
		state = "stopped"
	}
	if r.cancel != nil {
		state = "running"
	}
	return runtime.ServiceStatus{Name: ClaimReconcilerModuleName, State: state, Started: r.cancel != nil, StartedAt: r.started, LastError: r.lastErr}
}

func (r *ClaimReconciler) loop(ctx context.Context, done chan<- struct{}) {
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

func (r *ClaimReconciler) runAndRecord(ctx context.Context) {
	err := r.RunOnce(ctx)
	r.mu.Lock()
	if err != nil && !errors.Is(err, context.Canceled) && !expectedClaimReconcilerStandbyError(err) {
		r.lastErr = err.Error()
	} else {
		r.lastErr = ""
	}
	r.mu.Unlock()
	if err != nil && !errors.Is(err, context.Canceled) && !expectedClaimReconcilerStandbyError(err) && r.logger != nil {
		r.logger.Warn("catalog claim reconciliation pass failed", "error", err)
	}
}

func (r *ClaimReconciler) RunOnce(ctx context.Context) error {
	if !r.config.Enabled {
		return nil
	}
	candidates, err := r.catalog.ListUsageClaimReconciliationCandidates(ctx)
	if err != nil {
		return err
	}
	var joined error
	for _, candidate := range candidates {
		claim := candidate.Claim
		target, diagnostic, evidence, verified := r.resolve(ctx, candidate.EmbeddingType, claim)
		if !verified {
			continue
		}
		if claim.State == target && (target != model.ClaimUnresolved || claim.Diagnostic == diagnostic) {
			continue
		}
		operationIdentity := strings.Join([]string{"catalog-claim-reconcile", string(claim.ID), string(target), hashJSON(struct {
			Evidence   model.LocalClaimTombstone
			Diagnostic string
		}{evidence, diagnostic})}, ":")
		if _, err := r.catalog.ReconcileUsageClaim(ctx, claim.ID, target, diagnostic, operationIdentity); err != nil {
			// A root-authority leader may be a system-Raft follower. Its proposal
			// is deterministic and may already be committed even when the
			// leader-only response read is unavailable; the next pass observes
			// locally applied state and safely retries if necessary.
			if status.Code(err) == codes.Unavailable {
				continue
			}
			joined = errors.Join(joined, err)
		}
	}
	return joined
}

func (r *ClaimReconciler) resolve(ctx context.Context, item model.EmbeddingType, claim model.UsageClaim) (model.ClaimState, string, model.LocalClaimTombstone, bool) {
	local, err := r.roots.ReadUsageClaimRoot(ctx, claim)
	if err != nil {
		switch status.Code(err) {
		case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
			return claim.State, "", model.LocalClaimTombstone{}, false
		case codes.NotFound:
			return model.ClaimUnresolved, "authoritative usage claim root is missing", model.LocalClaimTombstone{}, true
		default:
			return model.ClaimUnresolved, "authoritative usage claim root could not be verified", model.LocalClaimTombstone{}, true
		}
	}
	if local.UsageClaimID != string(claim.ID) || local.EmbeddingTypeID != string(claim.EmbeddingTypeID) || local.EmbeddingTypeFingerprint != claim.EmbeddingTypeFingerprint || local.Root != claim.Root {
		return model.ClaimUnresolved, "authoritative usage claim root does not match the global claim", local, true
	}
	switch local.State {
	case model.LocalClaimBound:
		if claim.State == model.ClaimReleased {
			return model.ClaimUnresolved, "global usage claim was released while its authoritative root remains bound", local, true
		}
		if item.Lifecycle != model.LifecycleActive && item.Lifecycle != model.LifecycleDeprecated {
			return model.ClaimUnresolved, "authoritative usage claim root remains bound after embedding type retirement", local, true
		}
		return model.ClaimBound, "", local, true
	case model.LocalClaimAbandoned, model.LocalClaimDeleted:
		return model.ClaimReleased, "", local, true
	default:
		return model.ClaimUnresolved, "authoritative usage claim root has an invalid state", local, true
	}
}

func expectedClaimReconcilerStandbyError(err error) bool {
	switch status.Code(err) {
	case codes.Aborted, codes.Unavailable:
		return true
	default:
		return false
	}
}
