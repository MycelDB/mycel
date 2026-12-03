package graphstorage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

func TestRecoveryIgnoresCorruptUncommittedPreparedPayload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	controller := &faultinject.Controller{}
	injected := errors.New("stop before commit")
	if err := controller.Arm(faultinject.CommitRecordAppend, 1, injected); err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithOptions(ctx, dir, Options{Faults: controller})
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := store.Begin(ctx)
	_ = tx.SetIdentity("corrupt-uncommitted", uuid.New())
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	_ = tx.PutNode(graph.Node{ID: uuid.New(), DomainID: uuid.New()})
	if err := tx.Commit(); !errors.Is(err, injected) {
		t.Fatalf("Commit() error = %v", err)
	}
	_ = store.Close()
	path := filepath.Join(dir, "segments", "nodes-000001.kseg")
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Seek(segmentHeaderLen+recordHeaderLen, 0); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0xff}); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	_ = file.Close()
	reopened, err := Open(ctx, dir)
	if err != nil {
		t.Fatalf("Open() rejected corrupt uncommitted payload: %v", err)
	}
	defer reopened.Close()
	if reopened.VisibleWatermark() != 0 {
		t.Fatalf("watermark = %d, want 0", reopened.VisibleWatermark())
	}
}

func TestRecoveryIgnoresCorruptUncommittedDomainSchemaPayload(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	controller := &faultinject.Controller{}
	injected := errors.New("stop before schema commit")
	if err := controller.Arm(faultinject.CommitRecordAppend, 1, injected); err != nil {
		t.Fatal(err)
	}
	store, err := OpenWithOptions(ctx, dir, Options{Faults: controller})
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	tx, _ := store.Begin(ctx)
	_ = tx.SetIdentity("corrupt-uncommitted-schema", uuid.New())
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	_ = tx.PutDomainSchema(schema.DomainSchema{DomainID: domainID, Mode: schema.SchemaModePermissive})
	if err := tx.Commit(); !errors.Is(err, injected) {
		t.Fatalf("Commit() error = %v", err)
	}
	_ = store.Close()
	path := filepath.Join(dir, "segments", "schema-000001.kseg")
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Seek(segmentHeaderLen+recordHeaderLen, 0); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if _, err := file.Write([]byte{0xff}); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	_ = file.Close()
	reopened, err := Open(ctx, dir)
	if err != nil {
		t.Fatalf("Open() rejected corrupt uncommitted schema payload: %v", err)
	}
	defer reopened.Close()
	if reopened.VisibleWatermark() != 0 {
		t.Fatalf("watermark = %d, want 0", reopened.VisibleWatermark())
	}
	if _, _, err := reopened.GetDomainSchema(ctx); !errors.Is(err, ErrNotFound) {
		t.Fatalf("uncommitted schema became visible: %v", err)
	}
}

func TestRecoveryFailsClosedForMissingCommittedGraphFamily(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := store.Begin(ctx)
	_ = tx.SetIdentity("missing-graph-family", uuid.New())
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	_ = tx.PutNode(graph.Node{ID: uuid.New(), DomainID: uuid.New()})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "segments", "nodes-000001.kseg")); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(ctx, dir); err == nil {
		_ = reopened.Close()
		t.Fatal("Open() succeeded with a missing committed graph-family record")
	}
}
