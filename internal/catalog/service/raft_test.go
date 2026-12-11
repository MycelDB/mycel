package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/consensus"
)

func TestEmbeddingCatalogRaftReplayAndSnapshotRestore(t *testing.T) {
	ctx := context.Background()
	source := newTestModule(t)
	input := typeInput("raft", "space-raft", 16)
	item := model.EmbeddingType{ID: input.ID, Key: input.Key, DisplayName: input.DisplayName, SpaceID: input.SpaceID, Dimensions: input.Dimensions, NumericalContract: input.NumericalContract, Lifecycle: model.LifecycleActive}
	item.CreatedAt = time.Unix(1700000000, 0).UTC()
	item.UpdatedAt = item.CreatedAt
	item.StructuralFingerprint = structuralFingerprint(item)
	item.ETag = typeETag(item)
	cmd := mutation{Version: 1, Kind: mutationCreateType, CommandID: "create-raft", At: item.CreatedAt, Type: &item}
	payload, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	raftCommand := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeEmbeddingCatalogV1, payload, cmd.CommandID)
	sm := RaftStateMachine{Module: source}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, raftCommand); err != nil {
		t.Fatalf("ApplyCommand() error = %v", err)
	}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, raftCommand); err != nil {
		t.Fatalf("replay ApplyCommand() error = %v", err)
	}
	snapshot, err := sm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot() error = %v", err)
	}
	restored := newTestModule(t)
	if err := (RaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatalf("RestoreSnapshot() error = %v", err)
	}
	got, err := restored.GetEmbeddingType(ctx, item.ID)
	if err != nil {
		t.Fatalf("GetEmbeddingType() error = %v", err)
	}
	if got.StructuralFingerprint != item.StructuralFingerprint {
		t.Fatalf("restored fingerprint = %q, want %q", got.StructuralFingerprint, item.StructuralFingerprint)
	}

	corrupt := append([]byte(nil), snapshot...)
	corrupt[len(corrupt)-1] ^= 0xff
	if err := (RaftStateMachine{Module: restored}).RestoreSnapshot(corrupt); err == nil {
		t.Fatal("corrupt snapshot restore succeeded")
	}
}

func TestEmbeddingCatalogSnapshotPreservesRetirementOperation(t *testing.T) {
	ctx := context.Background()
	source := newTestModule(t)
	created, err := source.CreateEmbeddingType(ctx, typeInput("snapshot-retirement", "space", 8))
	if err != nil {
		t.Fatal(err)
	}
	claim, err := source.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: created.ID, OwnerPartitionID: "partition-3", Root: model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: "snapshot-reserve"})
	if err != nil {
		t.Fatal(err)
	}
	deprecated, err := source.DeprecateEmbeddingType(ctx, created.ID, created.ETag, "migration", "snapshot-deprecate")
	if err != nil {
		t.Fatal(err)
	}
	_, waiting, err := source.RequestRetireEmbeddingType(ctx, created.ID, deprecated.ETag, "snapshot-retire")
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := (RaftStateMachine{Module: source}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newTestModule(t)
	if err := (RaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	recovered, err := restored.GetCatalogOperation(ctx, waiting.ID)
	if err != nil {
		t.Fatal(err)
	}
	if recovered != waiting {
		t.Fatalf("restored operation = %+v, want %+v", recovered, waiting)
	}
	if _, err := restored.AcknowledgeRetirementFence(ctx, claim.ID, 19, "snapshot-ack"); err != nil {
		t.Fatal(err)
	}
	completed, err := restored.GetCatalogOperation(ctx, waiting.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != model.CatalogOperationSucceeded {
		t.Fatalf("operation state = %s, want SUCCEEDED", completed.State)
	}
}

func TestUsageClaimOperationIdentityCannotMoveBetweenRoots(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)
	created, err := module.CreateEmbeddingType(ctx, typeInput("claim-idempotency", "space", 4))
	if err != nil {
		t.Fatal(err)
	}
	operation := "claim-operation"
	firstRoot := model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}
	if _, err := module.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: created.ID, OwnerPartitionID: "partition-1", Root: firstRoot, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: operation}); err != nil {
		t.Fatal(err)
	}
	_, err = module.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: created.ID, OwnerPartitionID: "partition-1", Root: model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: operation})
	if err == nil {
		t.Fatal("operation identity reuse across roots succeeded")
	}
}
