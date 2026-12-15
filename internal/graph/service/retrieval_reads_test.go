package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
)

func TestEmbeddingSetFreshnessUsesSelectedDataRevision(t *testing.T) {
	ctx := context.Background()
	module := newTestGraphRaftModule(t, ctx, t.TempDir())
	spaceID, domainID, nodeID := uuid.NewString(), uuid.New(), uuid.New()
	node := graphmodel.Node{ID: nodeID, DomainID: domainID, Properties: map[string]any{"source": "one"}}
	if _, _, _, err := module.applyGraphCommitRecordCommand(ctx, graphCommitRecord{
		Version: 2, SpaceID: spaceID, DomainID: domainID.String(), PutNodes: []graphmodel.Node{node}, OperationCount: 1,
	}, "freshness-create"); err != nil {
		t.Fatal(err)
	}
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindProperty, DynamicPath: "source"}
	set := embeddingmodel.Set{Sources: []derivedmodel.SourceSnapshot{{Ref: ref, Revision: derivedmodel.DomainRevision{ConsistencyDomainID: domainID.String(), Revision: 1}}}}
	store, err := module.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	freshness, err := embeddingSetFreshnessAt(ctx, store, set, 1)
	if err != nil || freshness != derivedmodel.FreshnessCurrent {
		t.Fatalf("revision 1 freshness=%s err=%v", freshness, err)
	}
	node.Properties["source"] = "two"
	if _, _, _, err := module.applyGraphCommitRecordCommand(ctx, graphCommitRecord{
		Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 1, PutNodes: []graphmodel.Node{node}, OperationCount: 1,
	}, "freshness-update"); err != nil {
		t.Fatal(err)
	}
	freshness, err = embeddingSetFreshnessAt(ctx, store, set, 2)
	if err != nil || freshness != derivedmodel.FreshnessStale {
		t.Fatalf("revision 2 freshness=%s err=%v", freshness, err)
	}
	freshness, err = embeddingSetFreshnessAt(ctx, store, set, 1)
	if err != nil || freshness != derivedmodel.FreshnessCurrent {
		t.Fatalf("historical revision freshness=%s err=%v", freshness, err)
	}
}
