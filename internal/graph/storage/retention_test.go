package graphstorage

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
)

func TestPruneHistoryAdvancesPersistentWatermarkAndRetainsAnchor(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	changing := graph.Node{ID: graph.NodeID(uuid.New()), DomainID: domainID, Properties: map[string]any{"version": "one"}}
	stable := graph.Node{ID: graph.NodeID(uuid.New()), DomainID: domainID, Properties: map[string]any{"version": "stable"}}
	tx, _ := store.Begin(ctx)
	_ = tx.PutNode(changing)
	_ = tx.PutNode(stable)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"two", "three", "four"} {
		changing.Properties["version"] = value
		commitNode(t, store, changing)
	}
	if err := store.PruneHistoryBefore(ctx, 3); err != nil {
		t.Fatal(err)
	}
	if watermark := store.RetentionWatermark(); watermark != 3 {
		t.Fatalf("watermark=%d, want 3", watermark)
	}
	if _, err := store.GetNodeAt(ctx, changing.ID, 2); !errors.Is(err, ErrSnapshotExpired) {
		t.Fatalf("revision 2 error=%v, want ErrSnapshotExpired", err)
	}
	if node, err := store.GetNodeAt(ctx, changing.ID, 3); err != nil || node.Properties["version"] != "three" {
		t.Fatalf("revision 3 node=%+v err=%v", node, err)
	}
	if node, err := store.GetNodeAt(ctx, stable.ID, 3); err != nil || node.Properties["version"] != "stable" {
		t.Fatalf("retained anchor node=%+v err=%v", node, err)
	}
	if err := store.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if watermark := store.RetentionWatermark(); watermark != 3 {
		t.Fatalf("reopened watermark=%d, want 3", watermark)
	}
	if _, err := store.GetNodeAt(ctx, changing.ID, 2); !errors.Is(err, ErrSnapshotExpired) {
		t.Fatalf("reopened revision 2 error=%v, want ErrSnapshotExpired", err)
	}
	if node, err := store.GetNodeAt(ctx, stable.ID, 3); err != nil || node.Properties["version"] != "stable" {
		t.Fatalf("reopened anchor node=%+v err=%v", node, err)
	}
}
