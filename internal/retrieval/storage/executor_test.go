package storage

import (
	"context"
	"errors"
	"testing"
)

type recordingDerivedOwner struct {
	items []InventoryItem
	err   error
}

func (o *recordingDerivedOwner) RebuildDerived(_ context.Context, _ Scope, item InventoryItem, _ uint64) error {
	o.items = append(o.items, item)
	return o.err
}

func TestSafeExecutorDispatchesOnlyRebuildableDerivedItems(t *testing.T) {
	owner := &recordingDerivedOwner{}
	executor := NewSafeExecutor(owner)
	scope := Scope{SpaceID: "space-1", DomainID: "domain-1"}
	item := InventoryItem{ItemID: "derived-1", Scope: scope, Classification: ClassificationRebuildableDerived, Kind: ItemKindLexicalGeneration, Regenerable: true}
	if err := executor.Execute(context.Background(), Execution{Scope: scope, Action: ActionRebuildDerived, SelectedItems: []InventoryItem{item}, BaseRevision: 7}); err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if len(owner.items) != 1 || owner.items[0].ItemID != item.ItemID {
		t.Fatalf("owner items = %+v", owner.items)
	}
}

func TestSafeExecutorRejectsUnownedAndAuthoritativeActions(t *testing.T) {
	executor := NewSafeExecutor(&recordingDerivedOwner{})
	scope := Scope{SpaceID: "space-1", DomainID: "domain-1"}
	authoritative := InventoryItem{ItemID: "authoritative-1", Scope: scope, Classification: ClassificationAuthoritative, Kind: ItemKindAuthoritativeVectorSegment}
	if err := executor.Execute(context.Background(), Execution{Scope: scope, Action: ActionRebuildDerived, SelectedItems: []InventoryItem{authoritative}}); !errors.Is(err, ErrUnsupportedExecution) {
		t.Fatalf("Execute() error = %v, want ErrUnsupportedExecution", err)
	}
	if executor.Supports(ActionArchiveAmbiguousLegacy) || executor.Supports(ActionResetAuthoritativeEmbeddings) {
		t.Fatal("unsafe archive/reset action unexpectedly supported")
	}
}

func TestSafeExecutorHonorsCancellationBeforeOwnerWork(t *testing.T) {
	owner := &recordingDerivedOwner{}
	executor := NewSafeExecutor(owner)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	scope := Scope{SpaceID: "space-1", DomainID: "domain-1"}
	item := InventoryItem{ItemID: "derived-1", Scope: scope, Classification: ClassificationRebuildableDerived, Kind: ItemKindLexicalGeneration, Regenerable: true}
	if err := executor.Execute(ctx, Execution{Scope: scope, Action: ActionRebuildDerived, SelectedItems: []InventoryItem{item}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Execute() error = %v, want context.Canceled", err)
	}
	if len(owner.items) != 0 {
		t.Fatalf("owner called after cancellation: %+v", owner.items)
	}
}
