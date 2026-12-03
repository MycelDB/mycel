package graphstorage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

func TestAuthoritativeTransactionCommitAndCommandReplay(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	commandID := "graph-command-one"
	transactionID := uuid.New()
	node := graph.Node{ID: uuid.New(), DomainID: uuid.New(), Content: "committed"}
	commit := func(store *LocalStore) CommitInfo {
		t.Helper()
		tx, err := store.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.SetIdentity(commandID, transactionID); err != nil {
			t.Fatal(err)
		}
		if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{"change":"node.created"}`)}); err != nil {
			t.Fatal(err)
		}
		if err := tx.PutNode(node); err != nil {
			t.Fatal(err)
		}
		info, err := tx.CommitWithInfo()
		if err != nil {
			t.Fatal(err)
		}
		return info
	}
	first := commit(store)
	if first.NextRevision != 1 || first.IdempotentReplay || first.TxnID != transactionID || first.CommandID != commandID {
		t.Fatalf("first commit = %+v", first)
	}
	second := commit(store)
	if second.NextRevision != 1 || !second.IdempotentReplay || store.VisibleWatermark() != 1 {
		t.Fatalf("replay = %+v watermark=%d", second, store.VisibleWatermark())
	}
	snapshots, err := store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 || snapshots[0].Commit.Revision != 1 || snapshots[0].Commit.PreviousRevision != 0 || snapshots[0].Commit.CommandID != commandID || len(snapshots[0].Commit.Records) != 2 {
		t.Fatalf("transaction snapshots = %+v", snapshots)
	}
	if err := validateTransactionCommit(snapshots[0].Commit); err != nil {
		t.Fatalf("validate transaction commit: %v", err)
	}
	if snapshots[0].ChangeBatch.Revision != 1 || string(snapshots[0].ChangeBatch.Payload) != `{"change":"node.created"}` {
		t.Fatalf("change batch = %+v", snapshots[0].ChangeBatch)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	third := commit(store)
	if third.NextRevision != 1 || !third.IdempotentReplay || store.VisibleWatermark() != 1 {
		t.Fatalf("replay after reopen = %+v watermark=%d", third, store.VisibleWatermark())
	}
	if _, err := store.GetNode(ctx, node.ID); err != nil {
		t.Fatalf("committed node missing after reopen: %v", err)
	}
}

func TestAuthoritativeTransactionCommitsSchemaCatalogAndGraphAtomically(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	value := schema.DomainSchema{DomainID: domainID, Name: "documents", Mode: schema.SchemaModeStrict}
	value.Catalog.Revision = 1
	node := graph.Node{ID: uuid.New(), DomainID: domainID, Content: "committed with schema"}
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetIdentity("schema-and-graph", uuid.New()); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{"change":"schema.applied"}`)}); err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: domainID, Revision: 0})
	tx.ExpectDomainSchemaCatalogRevision(0)
	if err := tx.PutDomainSchema(value); err != nil {
		t.Fatal(err)
	}
	if err := tx.PutNode(node); err != nil {
		t.Fatal(err)
	}
	info, err := tx.CommitWithInfo()
	if err != nil {
		t.Fatal(err)
	}
	if info.NextRevision != 1 || store.VisibleWatermark() != 1 {
		t.Fatalf("commit=%+v watermark=%d", info, store.VisibleWatermark())
	}
	stored, schemaRevision, err := store.GetDomainSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Name != value.Name || stored.Catalog.Revision != 1 || schemaRevision != 1 {
		t.Fatalf("stored schema=%+v revision=%d", stored, schemaRevision)
	}
	if _, err := store.GetNode(ctx, node.ID); err != nil {
		t.Fatalf("committed node: %v", err)
	}

	stale, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = stale.SetIdentity("stale-schema-catalog", uuid.New())
	_ = stale.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	stale.ExpectDomainSchemaCatalogRevision(0)
	if err := stale.PutDomainSchema(value); err != nil {
		t.Fatal(err)
	}
	if err := stale.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale schema commit error=%v, want conflict", err)
	}
	if store.VisibleWatermark() != 1 {
		t.Fatalf("stale schema commit advanced watermark to %d", store.VisibleWatermark())
	}

	snapshots, err := store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 1 || len(snapshots[0].Commit.Records) != 3 {
		t.Fatalf("transaction snapshots=%+v", snapshots)
	}
	families := snapshots[0].Commit.ParticipatingFamilies
	if len(families) != 3 || families[0].Family != FamilyGraphNode || families[1].Family != FamilyDomainSchema || families[2].Family != FamilyJournal {
		t.Fatalf("participating families=%+v", families)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	stored, schemaRevision, err = store.GetDomainSchema(ctx)
	if err != nil || stored.Name != value.Name || schemaRevision != 1 {
		t.Fatalf("recovered schema=%+v revision=%d err=%v", stored, schemaRevision, err)
	}
	if _, err := store.GetNode(ctx, node.ID); err != nil {
		t.Fatalf("recovered node: %v", err)
	}
}

func TestCheckpointRecoveryPreservesAuthoritativeDomainSchemaHistory(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	commit := func(command string, expectedDomainRevision, expectedCatalogRevision uint64, name string) {
		t.Helper()
		value := schema.DomainSchema{DomainID: domainID, Name: name, Mode: schema.SchemaModePermissive}
		value.Catalog.Revision = expectedDomainRevision + 1
		tx, err := store.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = tx.SetIdentity(command, uuid.New())
		_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
		tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: domainID, Revision: expectedDomainRevision})
		tx.ExpectDomainSchemaCatalogRevision(expectedCatalogRevision)
		if err := tx.PutDomainSchema(value); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	commit("schema-checkpoint-v1", 0, 0, "v1")
	if err := store.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	commit("schema-checkpoint-v2", 1, 1, "v2")
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	value, revision, err := store.GetDomainSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if store.VisibleWatermark() != 2 || revision != 2 || value.Name != "v2" || value.Catalog.Revision != 2 {
		t.Fatalf("recovered watermark=%d schema_revision=%d schema=%+v", store.VisibleWatermark(), revision, value)
	}
	versions, err := store.DomainSchemaVersionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 || versions[0].Revision != 1 || versions[1].Revision != 2 {
		t.Fatalf("schema versions=%+v", versions)
	}
}

func TestRecoveryFailsClosedForMissingCommittedDomainSchema(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	tx, _ := store.Begin(ctx)
	_ = tx.SetIdentity("missing-domain-schema", uuid.New())
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	if err := tx.PutDomainSchema(schema.DomainSchema{DomainID: domainID, Mode: schema.SchemaModePermissive}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "segments", "schema-000001.kseg")); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(ctx, dir); err == nil {
		_ = reopened.Close()
		t.Fatal("Open() succeeded with a missing committed domain schema")
	}
}

func TestRejectedTransactionConsumesNoDomainRevision(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevision(1)
	if err := tx.PutNode(graph.Node{ID: uuid.New(), DomainID: uuid.New()}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("Commit() error = %v, want conflict", err)
	}
	if store.VisibleWatermark() != 0 {
		t.Fatalf("rejected transaction advanced watermark to %d", store.VisibleWatermark())
	}
	batches, err := store.CommittedChangeBatches(ctx, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(batches) != 0 {
		t.Fatalf("rejected transaction published batches: %+v", batches)
	}
}

func TestPreparedRecordsRemainInvisibleWithoutCommitRecord(t *testing.T) {
	cases := []struct {
		point      faultinject.Point
		occurrence uint64
	}{
		{faultinject.FamilyRecordAppend, 1},
		{faultinject.FamilyRecordAppend, 2},
		{faultinject.FamilyRecordAppend, 3},
		{faultinject.FamilyRecordAppend, 4},
		{faultinject.FamilyRecordSync, 1},
		{faultinject.FamilyRecordSync, 2},
		{faultinject.FamilyRecordSync, 3},
		{faultinject.CommitRecordAppend, 1},
	}
	for _, test := range cases {
		t.Run(fmt.Sprintf("%s-%d", test.point, test.occurrence), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			controller := &faultinject.Controller{}
			injected := errors.New("injected pre-commit failure")
			if err := controller.Arm(test.point, test.occurrence, injected); err != nil {
				t.Fatal(err)
			}
			store, err := OpenWithOptions(ctx, dir, Options{Faults: controller})
			if err != nil {
				t.Fatal(err)
			}
			domainID := graph.DomainID(uuid.New())
			parent := graph.Node{ID: uuid.New(), DomainID: domainID}
			child := graph.Node{ID: uuid.New(), DomainID: domainID}
			edge := graph.Edge{ID: uuid.New(), DomainID: domainID, FromID: parent.ID, ToID: child.ID}
			tx, _ := store.Begin(ctx)
			_ = tx.SetIdentity(fmt.Sprintf("precommit-%s-%d", test.point, test.occurrence), uuid.New())
			_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
			_ = tx.PutNode(parent)
			_ = tx.PutNode(child)
			_ = tx.PutEdge(edge)
			if err := tx.Commit(); !errors.Is(err, injected) {
				t.Fatalf("Commit() error = %v, want injected", err)
			}
			if store.VisibleWatermark() != 0 {
				t.Fatalf("watermark = %d, want 0", store.VisibleWatermark())
			}
			_ = store.Close()
			store, err = Open(ctx, dir)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer store.Close()
			if store.VisibleWatermark() != 0 {
				t.Fatalf("reopened watermark = %d, want 0", store.VisibleWatermark())
			}
			if _, err := store.GetNode(ctx, parent.ID); !errors.Is(err, ErrNotFound) {
				t.Fatalf("prepared node became visible: %v", err)
			}
		})
	}
}

func TestDurableCommitRecoversBeforeWatermarkPublication(t *testing.T) {
	for _, point := range []faultinject.Point{faultinject.CommitRecordSync, faultinject.VisibleWatermarkPublish} {
		t.Run(string(point), func(t *testing.T) {
			ctx := context.Background()
			dir := t.TempDir()
			controller := &faultinject.Controller{}
			injected := errors.New("injected post-commit failure")
			if err := controller.Arm(point, 1, injected); err != nil {
				t.Fatal(err)
			}
			store, err := OpenWithOptions(ctx, dir, Options{Faults: controller})
			if err != nil {
				t.Fatal(err)
			}
			node := graph.Node{ID: uuid.New(), DomainID: uuid.New()}
			tx, _ := store.Begin(ctx)
			_ = tx.SetIdentity("postcommit-"+string(point), uuid.New())
			_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
			_ = tx.PutNode(node)
			if err := tx.Commit(); !errors.Is(err, injected) {
				t.Fatalf("Commit() error = %v, want injected", err)
			}
			if store.State() != StoreStateError || store.VisibleWatermark() != 0 {
				t.Fatalf("state=%s watermark=%d", store.State(), store.VisibleWatermark())
			}
			_ = store.Close()
			store, err = Open(ctx, dir)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer store.Close()
			if store.VisibleWatermark() != 1 {
				t.Fatalf("recovered watermark = %d, want 1", store.VisibleWatermark())
			}
			if _, err := store.GetNode(ctx, node.ID); err != nil {
				t.Fatalf("recovered node: %v", err)
			}
			batches, err := store.CommittedChangeBatches(ctx, 0)
			if err != nil || len(batches) != 1 {
				t.Fatalf("recovered batches=%+v err=%v", batches, err)
			}
		})
	}
}

func TestRecoveryFailsClosedForMissingCommittedChangeBatch(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := store.Begin(ctx)
	_ = tx.SetIdentity("missing-change-batch", uuid.New())
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	_ = tx.PutNode(graph.Node{ID: uuid.New(), DomainID: uuid.New()})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "segments", "journal-000001.kseg")); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(ctx, dir); err == nil {
		_ = reopened.Close()
		t.Fatal("Open() succeeded with a missing committed change batch")
	}
}

func TestRecoveryFaultKeepsStoreUnready(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	tx, _ := store.Begin(ctx)
	_ = tx.SetIdentity("recovery-fault", uuid.New())
	_ = tx.SetChangeBatch(ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{}`)})
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	controller := &faultinject.Controller{}
	injected := errors.New("recovery stopped")
	if err := controller.Arm(faultinject.RecoveryCommittedTransaction, 1, injected); err != nil {
		t.Fatal(err)
	}
	if reopened, err := OpenWithOptions(ctx, dir, Options{Faults: controller}); !errors.Is(err, injected) {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("OpenWithOptions() error = %v, want injected", err)
	}
}
