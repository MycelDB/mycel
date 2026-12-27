package testutil

import (
	"context"
	"errors"
	"time"

	"github.com/myceldb/mycel/internal/clustering/consensus"
)

// TickUntil advances a multi-group Raft cluster until ready returns true or ctx ends.
func TickUntil(ctx context.Context, groups *consensus.MultiGroup, interval time.Duration, ready func() bool) error {
	if groups == nil {
		return errors.New("Raft multi-group is required")
	}
	if ready == nil {
		return errors.New("Raft readiness predicate is required")
	}
	if interval <= 0 {
		return errors.New("Raft tick interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		groups.Tick()
		if ready() {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
