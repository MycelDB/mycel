package service

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	graphstorage "github.com/myceldb/mycel/internal/graph/storage"
)

func TestSecurityOverlayInvalidatesDerivedStateAndOverridesPinnedSnapshots(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := uuid.New()
	source := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindProperty, DynamicPath: "source"}
	target := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindProperty, DynamicPath: "derived"}
	entity := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindEntity}
	node := domaingraph.Node{ID: nodeID, DomainID: domainID, Properties: map[string]any{"source": "a", "derived": "A"}}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []domaingraph.Node{node}, OperationCount: 1}, "security-create"); err != nil {
		t.Fatal(err)
	}
	publication := derived.DerivedState{Target: target, Provenance: derived.DerivationProvenance{DefinitionVersionID: "v1", Sources: []derived.SourceSnapshot{{Ref: source, Revision: derived.DomainRevision{ConsistencyDomainID: domainID.String(), Revision: 1}}}}}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 1, DependencyPublications: []derived.DerivedState{publication}, OperationCount: 1}, "security-publish"); err != nil {
		t.Fatal(err)
	}
	invalidate := derived.SecurityOverlayMutation{Ref: entity, Action: derived.SecurityOverlayInvalidate}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 2, SecurityMutations: []derived.SecurityOverlayMutation{invalidate}, OperationCount: 1}, "security-invalidate"); err != nil {
		t.Fatal(err)
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetNodeAt(ctx, nodeID, 1); !errors.Is(err, graphstorage.ErrNotFound) {
		t.Fatalf("invalidated historical read error=%v, want not found", err)
	}
	state, err := m.DerivedState(ctx, spaceID, domainID.String(), target, 1)
	if err != nil || state.Freshness != derived.FreshnessInvalid {
		t.Fatalf("invalidated derived state=%+v err=%v", state, err)
	}

	clear := derived.SecurityOverlayMutation{Ref: entity, Action: derived.SecurityOverlayClear}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 3, SecurityMutations: []derived.SecurityOverlayMutation{clear}, OperationCount: 1}, "security-clear"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetNodeAt(ctx, nodeID, 1); err != nil {
		t.Fatalf("cleared historical read: %v", err)
	}
	erase := derived.SecurityOverlayMutation{Ref: entity, Action: derived.SecurityOverlayErase}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 4, SecurityMutations: []derived.SecurityOverlayMutation{erase}, OperationCount: 1}, "security-erase"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetNodeAt(ctx, nodeID, 1); !errors.Is(err, graphstorage.ErrNotFound) {
		t.Fatalf("erased historical read error=%v, want not found", err)
	}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 5, SecurityMutations: []derived.SecurityOverlayMutation{clear}, OperationCount: 1}, "security-illegal-clear"); err == nil || store.Revision() != 5 {
		t.Fatalf("clear erased entity err=%v revision=%d", err, store.Revision())
	}

	snapshot, err := (RaftStateMachine{Module: m, PartitionID: 0, PartitionCount: 1}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newTestGraphRaftModule(t, ctx, t.TempDir())
	if err := (RaftStateMachine{Module: restored, PartitionID: 0, PartitionCount: 1}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	restoredStore, err := restored.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restoredStore.GetNodeAt(ctx, nodeID, 1); !errors.Is(err, graphstorage.ErrNotFound) {
		t.Fatalf("snapshot-restored erased historical read error=%v", err)
	}
	state, err = restored.DerivedState(ctx, spaceID, domainID.String(), target, 1)
	if err != nil || state.Freshness != derived.FreshnessInvalid {
		t.Fatalf("snapshot-restored derived state=%+v err=%v", state, err)
	}
}
