package storage

import (
	"context"
	"errors"
	"fmt"
)

var ErrUnsupportedExecution = errors.New("retrieval storage: unsupported execution")

// DerivedRebuildOwner rebuilds a classified derived artifact through the
// subsystem that owns its publication semantics. Implementations must not
// mutate authoritative graph state from a filesystem callback.
type DerivedRebuildOwner interface {
	RebuildDerived(context.Context, Scope, InventoryItem, uint64) error
}

// SafeExecutor dispatches only actions with an explicitly configured subsystem
// owner. Ambiguous archive and authoritative reset remain unsupported until
// their archive and replicated deletion owners are installed.
type SafeExecutor struct {
	derived DerivedRebuildOwner
}

func NewSafeExecutor(derived DerivedRebuildOwner) *SafeExecutor {
	return &SafeExecutor{derived: derived}
}

func (e *SafeExecutor) Supports(action Action) bool {
	return e != nil && action == ActionRebuildDerived && e.derived != nil
}

func (e *SafeExecutor) Execute(ctx context.Context, execution Execution) error {
	if !e.Supports(execution.Action) {
		return fmt.Errorf("%w: action %d", ErrUnsupportedExecution, execution.Action)
	}
	if len(execution.SelectedItems) == 0 {
		return fmt.Errorf("%w: no selected items", ErrUnsupportedExecution)
	}
	for _, item := range execution.SelectedItems {
		if err := ctx.Err(); err != nil {
			return err
		}
		if item.Scope != execution.Scope || item.Classification != ClassificationRebuildableDerived || !item.Regenerable {
			return fmt.Errorf("%w: selected item is not rebuildable", ErrUnsupportedExecution)
		}
		if err := e.derived.RebuildDerived(ctx, execution.Scope, item, execution.BaseRevision); err != nil {
			return fmt.Errorf("rebuild derived retrieval storage item: %w", err)
		}
	}
	return nil
}
