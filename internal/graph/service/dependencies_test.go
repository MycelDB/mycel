package service

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graphchange "github.com/myceldb/mycel/internal/graph/change"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAuthoritativeDependencyPublicationInvalidationAndRebuild(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	m := newTestGraphRaftModule(t, ctx, dataDir)
	spaceID := uuid.NewString()
	domainID := uuid.New()
	nodeID := uuid.New()
	source := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindProperty, DynamicPath: "source"}
	target := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: nodeID.String(), Kind: derived.DataKindProperty, DynamicPath: "derived"}

	node := domaingraph.Node{ID: nodeID, DomainID: domainID, Properties: map[string]any{"source": "a", "derived": "A", "other": "one"}}
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 0, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, "dependency-create"); err != nil {
		t.Fatal(err)
	}
	publication := derived.DerivedState{Target: target, Provenance: derived.DerivationProvenance{
		DefinitionVersionID: "definition-v1",
		Sources:             []derived.SourceSnapshot{{Ref: source, Revision: derived.DomainRevision{ConsistencyDomainID: domainID.String(), Revision: 1}}},
	}}
	node.Properties["derived"] = "A2"
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 1, PutNodes: []domaingraph.Node{node}, DependencyPublications: []derived.DerivedState{publication}, OperationCount: 2}, "dependency-publish"); err != nil {
		t.Fatal(err)
	}
	state, err := m.DerivedState(ctx, spaceID, domainID.String(), target, 2)
	if err != nil || state.Freshness != derived.FreshnessCurrent || state.Provenance.PublishedRevision.Revision != 2 {
		t.Fatalf("published state=%+v err=%v", state, err)
	}

	node.Properties["other"] = "two"
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 2, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, "dependency-unrelated"); err != nil {
		t.Fatal(err)
	}
	state, err = m.DerivedState(ctx, spaceID, domainID.String(), target, 3)
	if err != nil || state.Freshness != derived.FreshnessCurrent {
		t.Fatalf("unrelated update state=%+v err=%v", state, err)
	}

	node.Properties["source"] = "b"
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 3, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, "dependency-source-change"); err != nil {
		t.Fatal(err)
	}
	state, err = m.DerivedState(ctx, spaceID, domainID.String(), target, 4)
	if err != nil || state.Freshness != derived.FreshnessStale {
		t.Fatalf("source update state=%+v err=%v", state, err)
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	if watermark := store.RetentionWatermark(); watermark != 1 {
		t.Fatalf("retention watermark=%d, want 1", watermark)
	}
	batches, err := store.CommittedChangeBatches(ctx, 3)
	if err != nil || len(batches) != 1 {
		t.Fatalf("batches=%+v err=%v", batches, err)
	}
	var event graphchange.CommittedEvent
	if err := json.Unmarshal(batches[0].Payload, &event); err != nil {
		t.Fatal(err)
	}
	if len(event.InvalidatedDataRefs) != 1 || event.InvalidatedDataRefs[0].Key() != target.Key() {
		t.Fatalf("invalidated refs=%+v", event.InvalidatedDataRefs)
	}

	stalePublication := publication
	_, _, _, err = m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 4, DependencyPublications: []derived.DerivedState{stalePublication}, OperationCount: 1}, "dependency-stale-publish")
	if status.Code(err) != codes.Aborted || store.Revision() != 4 {
		t.Fatalf("stale publication err=%v revision=%d", err, store.Revision())
	}

	snapshot, err := (RaftStateMachine{Module: m, PartitionID: 0, PartitionCount: 1}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newTestGraphRaftModule(t, ctx, t.TempDir())
	if err := (RaftStateMachine{Module: restored, PartitionID: 0, PartitionCount: 1}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	state, err = restored.DerivedState(ctx, spaceID, domainID.String(), target, 4)
	if err != nil || state.Freshness != derived.FreshnessStale {
		t.Fatalf("snapshot-restored state=%+v err=%v", state, err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	m.mu.Lock()
	delete(m.stores, domainStoreKey{SpaceID: spaceID, DomainID: domainID.String()})
	delete(m.dependencies, domainStoreKey{SpaceID: spaceID, DomainID: domainID.String()})
	m.mu.Unlock()
	reopened := newTestGraphRaftModule(t, ctx, dataDir)
	state, err = reopened.DerivedState(ctx, spaceID, domainID.String(), target, 4)
	if err != nil || state.Freshness != derived.FreshnessStale {
		t.Fatalf("reopened state=%+v err=%v", state, err)
	}
}
