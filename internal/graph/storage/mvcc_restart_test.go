package graphstorage

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
)

func TestCheckpointReopenPreservesPinnedUpdateDeleteHistory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	original := graph.Node{ID: nodeID, DomainID: domainID, Properties: map[string]any{"title": "one"}}
	commitNode(t, store, original)
	updated := cloneNode(original)
	updated.Properties["title"] = "two"
	commitNode(t, store, updated)
	deleteNode(t, store, nodeID)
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
	atOne, err := store.GetNodeAt(ctx, nodeID, 1)
	if err != nil || atOne.Properties["title"] != "one" || atOne.EntityRevision != 1 {
		t.Fatalf("revision 1 = %+v, %v", atOne, err)
	}
	atTwo, err := store.GetNodeAt(ctx, nodeID, 2)
	if err != nil || atTwo.Properties["title"] != "two" || atTwo.EntityRevision != 2 {
		t.Fatalf("revision 2 = %+v, %v", atTwo, err)
	}
	if _, err := store.GetNodeAt(ctx, nodeID, 3); !errors.Is(err, ErrNotFound) {
		t.Fatalf("revision 3 error = %v, want ErrNotFound", err)
	}
	ref := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindProperty, DynamicPath: "title"}
	if revision, found, err := store.DataRevisionAt(ctx, ref, 1); err != nil || !found || revision != 1 {
		t.Fatalf("data revision at 1 = %d found=%v err=%v", revision, found, err)
	}
	if revision, found, err := store.DataRevisionAt(ctx, ref, 2); err != nil || !found || revision != 2 {
		t.Fatalf("data revision at 2 = %d found=%v err=%v", revision, found, err)
	}
}

func commitNode(t *testing.T, store *LocalStore, node graph.Node) {
	t.Helper()
	tx, err := store.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.PutNode(node); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func deleteNode(t *testing.T, store *LocalStore, nodeID graph.NodeID) {
	t.Helper()
	tx, err := store.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.DeleteNode(nodeID); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
