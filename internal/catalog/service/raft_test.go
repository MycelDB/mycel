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
