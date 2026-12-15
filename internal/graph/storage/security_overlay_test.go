package graphstorage

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
)

func TestSecurityInvalidationAndErasureOverridePinnedHistoryAndSurviveReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	node := graph.Node{ID: graph.NodeID(uuid.New()), DomainID: graph.DomainID(uuid.New()), Properties: map[string]any{"title": "retained"}}
	commitNode(t, store, node)
	ref := securityNodeRef(node.ID)

	commitSecurityMutation(t, store, derived.SecurityOverlayMutation{Ref: ref, Action: derived.SecurityOverlayInvalidate})
	if _, err := store.GetNodeAt(ctx, node.ID, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalidated pinned node error=%v, want ErrNotFound", err)
	}
	commitSecurityMutation(t, store, derived.SecurityOverlayMutation{Ref: ref, Action: derived.SecurityOverlayClear})
	if got, err := store.GetNodeAt(ctx, node.ID, 1); err != nil || got.ID != node.ID {
		t.Fatalf("cleared pinned node=%+v err=%v", got, err)
	}
	commitSecurityMutation(t, store, derived.SecurityOverlayMutation{Ref: ref, Action: derived.SecurityOverlayErase})
	if _, err := store.GetNodeAt(ctx, node.ID, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("erased pinned node error=%v, want ErrNotFound", err)
	}
	if err := store.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer store.Close()
	invalidated, erased, err := store.SecurityOverlay(ref)
	if err != nil || !invalidated || !erased {
		t.Fatalf("security overlay invalidated=%v erased=%v err=%v", invalidated, erased, err)
	}
	if _, err := store.GetNodeAt(ctx, node.ID, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("reopened erased pinned node error=%v, want ErrNotFound", err)
	}

	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := json.Marshal(securityOverlayBatch{SecurityMutations: []derived.SecurityOverlayMutation{{Ref: ref, Action: derived.SecurityOverlayClear}}})
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("clear erased entity error=%v, want ErrConflict", err)
	}
}

func commitSecurityMutation(t *testing.T, store *LocalStore, mutation derived.SecurityOverlayMutation) {
	t.Helper()
	payload, err := json.Marshal(securityOverlayBatch{SecurityMutations: []derived.SecurityOverlayMutation{mutation}})
	if err != nil {
		t.Fatal(err)
	}
	tx, err := store.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
