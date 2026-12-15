package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestBoundedLookupDoesNotOpenStoreOrUseNewerView(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	space, domain, id := uuid.NewString(), uuid.New(), uuid.New()
	tx := sessionmodel.GraphTransaction{SpaceID: space, DomainID: domain.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive}
	if m.BoundedNodeLookupReady(tx) {
		t.Fatal("cold store advertised bounded lookup")
	}
	if _, found, err := m.LookupNode(ctx, tx, id.String()); found || status.Code(err) != codes.Unavailable || len(m.stores) != 0 {
		t.Fatalf("cold store lookup = %v, %v; open stores = %d", found, err, len(m.stores))
	}
	node := graph.Node{ID: id, DomainID: domain, Properties: map[string]any{"status": "active"}}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: space, DomainID: domain.String(), PutNodes: []graph.Node{node}, OperationCount: 1}, "bounded-create"); err != nil {
		t.Fatal(err)
	}
	if _, found, err := m.LookupNode(ctx, tx, id.String()); err != nil || found {
		t.Fatalf("revision zero saw a later node: %v, %v", found, err)
	}
	tx.BaseRevision = 1
	got, found, err := m.LookupNode(ctx, tx, id.String())
	if err != nil || !found || got.Properties["status"] != "active" {
		t.Fatalf("pinned lookup = %v, %v, %v", got, found, err)
	}

	invalidate := derived.SecurityOverlayMutation{Ref: derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: id.String(), Kind: derived.DataKindEntity}, Action: derived.SecurityOverlayInvalidate}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: space, DomainID: domain.String(), BaseRevision: 1, SecurityMutations: []derived.SecurityOverlayMutation{invalidate}, OperationCount: 1}, "bounded-invalidate"); err != nil {
		t.Fatal(err)
	}
	readCtx, recorder := WithReadMetadataRecorder(ctx)
	if got, found, err := m.LookupNode(readCtx, tx, id.String()); err != nil || found || got.ID != uuid.Nil {
		t.Fatalf("security-hidden node lookup = %v, %v, %v", got, found, err)
	}
	if summary := recorder.Summary(); summary == nil || len(summary.Dependencies) != 0 {
		t.Fatalf("a missed lookup recorded private node dependencies: %+v", summary)
	}
	t.Run("snapshot preserves security fence", func(t *testing.T) {
		state := RaftStateMachine{Module: m, PartitionCount: 1}
		snapshot, err := state.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		restored := newTestGraphRaftModule(t, ctx, t.TempDir())
		state.Module = restored
		t.Cleanup(func() {
			if err := restored.Stop(context.Background()); err != nil {
				t.Error(err)
			}
		})
		if err := state.RestoreSnapshot(snapshot); err != nil {
			t.Fatal(err)
		}
		if epoch, err := restored.BoundedLookupSecurityRevision(ctx, tx); epoch != 2 || err != nil {
			t.Fatalf("restored snapshot fence = %d, %v; want 2", epoch, err)
		}
		if got, found, err := restored.LookupNode(ctx, tx, id.String()); got.ID != uuid.Nil || found || err != nil {
			t.Fatalf("restored snapshot exposed a security-hidden historical node: %t, %v", found, err)
		}
	})
	store, err := m.store(ctx, space, domain.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PruneHistoryBefore(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if _, found, err := m.LookupNode(ctx, tx, id.String()); !errors.Is(err, ErrSnapshotExpired) || found {
		t.Fatalf("expired snapshot was treated as a miss: %v, %v", found, err)
	}
	if _, err := m.BoundedLookupSecurityRevision(ctx, tx); !errors.Is(err, ErrSnapshotExpired) {
		t.Fatalf("expired snapshot fence = %v", err)
	}
	expiredLease := tx
	expiredLease.BaseRevision = 2
	expiredLease.ExpiresAt = time.Now().Add(-time.Second)
	if _, err := m.BoundedLookupSecurityRevision(ctx, expiredLease); !errors.Is(err, ErrSnapshotExpired) {
		t.Fatalf("expired lease fence = %v", err)
	}
	tx.BaseRevision = 3
	if _, found, err := m.LookupNode(ctx, tx, id.String()); found || status.Code(err) != codes.Unavailable {
		t.Fatalf("future snapshot was not rejected: %v, %v", found, err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, found, err := m.LookupNode(cancelled, tx, id.String()); found || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup = %v, %v", found, err)
	}
}
