package service

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/projection"
)

func TestIndexPartitionKeysAreTypedStableAndDoNotExposeSourceValues(t *testing.T) {
	kind, value, err := canonicalIndexPartitionValue("confidential-customer")
	if err != nil {
		t.Fatal(err)
	}
	key := digestPartitionKey(kind, value)
	if strings.Contains(key, value) || key != digestPartitionKey(kind, value) {
		t.Fatalf("partition key = %q", key)
	}
	integerKind, integerValue, err := canonicalIndexPartitionValue(int64(7))
	if err != nil {
		t.Fatal(err)
	}
	stringKind, stringValue, err := canonicalIndexPartitionValue("7")
	if err != nil {
		t.Fatal(err)
	}
	if digestPartitionKey(integerKind, integerValue) == digestPartitionKey(stringKind, stringValue) {
		t.Fatal("typed partition values collapsed to one identity")
	}
	if _, _, err := canonicalIndexPartitionValue(map[string]any{"secret": true}); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("unsupported source value error = %v", err)
	}
}

func TestStandaloneIndexProjectionControlAppliesCASRecords(t *testing.T) {
	ctx := context.Background()
	module := NewModule()
	spaceID, domainID := uuid.NewString(), uuid.NewString()
	scope := projection.Scope{SpaceID: spaceID, DomainID: domainID}
	id, err := projection.IDFor(projection.KindVectorIndex, scope, "vector-index/version/partition")
	if err != nil {
		t.Fatal(err)
	}
	definition := projection.Definition{ID: id, Kind: projection.KindVectorIndex, Scope: scope, Key: "vector-index/version/partition", ConfigurationHash: "hash", ConfigurationEpoch: 1, MaterializerVersion: "mycel-flat-v1"}
	definitionRecord := projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeDefinitionUpsert, Definition: &definition}
	if err := module.PublishIndexProjectionRecord(ctx, spaceID, definitionRecord, "definition"); err != nil {
		t.Fatal(err)
	}
	checkpoint := projection.Checkpoint{ProjectionID: id, Published: projection.Frontier{Revision: 4}, ConfigurationEpoch: 1, ConfigurationHash: "hash", MaterializerVersion: "mycel-flat-v1", FencingEpoch: 1, ArtifactGeneration: uuid.NewString(), State: projection.StateReady}
	record := projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeCheckpointPublish, Checkpoint: &checkpoint, Expected: &projection.CheckpointExpectation{ProjectionID: id}}
	if err := module.PublishIndexProjectionRecord(ctx, spaceID, record, "checkpoint"); err != nil {
		t.Fatal(err)
	}
	snapshot, err := module.IndexProjectionSnapshot(ctx, spaceID)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshot.Checkpoints) != 1 || snapshot.Checkpoints[0] != checkpoint {
		t.Fatalf("snapshot checkpoints = %#v", snapshot.Checkpoints)
	}
	conflict := checkpoint
	conflict.Published.Revision = 5
	badExpected := projection.CheckpointExpectation{ProjectionID: id}
	if err := module.PublishIndexProjectionRecord(ctx, spaceID, projection.Record{Version: projection.RecordVersion, Type: projection.RecordTypeCheckpointPublish, Checkpoint: &conflict, Expected: &badExpected}, "checkpoint-conflict"); err == nil {
		t.Fatal("checkpoint CAS conflict succeeded")
	}
}
