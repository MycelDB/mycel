package admin

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRetrievalMaintenanceStateRejectsUnknownTamperedAndDuplicateRecords(t *testing.T) {
	path := filepath.Join(t.TempDir(), "control", "retrieval-maintenance-operations.json")
	store, err := newRetrievalMaintenanceFileStateStore(path)
	if err != nil {
		t.Fatal(err)
	}
	record := validRetrievalMaintenanceStateRecord()
	if err := store.Save(retrievalMaintenanceStateSnapshot{Operations: []retrievalMaintenanceStateRecord{record}}); err != nil {
		t.Fatal(err)
	}
	if loaded, err := store.Load(); err != nil || len(loaded.Operations) != 1 {
		t.Fatalf("loaded=%+v err=%v", loaded, err)
	}

	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	document["unexpected"] = true
	writeMaintenanceStateJSON(t, path, document)
	if _, err := store.Load(); !errors.Is(err, errRetrievalMaintenanceState) {
		t.Fatalf("unknown field error=%v", err)
	}

	if err := store.Save(retrievalMaintenanceStateSnapshot{Operations: []retrievalMaintenanceStateRecord{record}}); err != nil {
		t.Fatal(err)
	}
	raw, err = os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fileState retrievalMaintenanceFileState
	if err := json.Unmarshal(raw, &fileState); err != nil {
		t.Fatal(err)
	}
	fileState.Operations[0].Digest = "0000000000000000000000000000000000000000000000000000000000000000"
	writeMaintenanceStateJSON(t, path, fileState)
	if _, err := store.Load(); !errors.Is(err, errRetrievalMaintenanceState) {
		t.Fatalf("tampered digest error=%v", err)
	}

	if err := store.Save(retrievalMaintenanceStateSnapshot{Operations: []retrievalMaintenanceStateRecord{record, record}}); !errors.Is(err, errRetrievalMaintenanceState) {
		t.Fatalf("duplicate save error=%v", err)
	}

	mismatched := record
	mismatched.Operation = proto.Clone(record.Operation).(*commonv1.LongRunningOperation)
	mismatched.Operation.Target = &commonv1.OperationTarget{ResourceType: "index", ResourceId: "different"}
	if err := store.Save(retrievalMaintenanceStateSnapshot{Operations: []retrievalMaintenanceStateRecord{mismatched}}); !errors.Is(err, errRetrievalMaintenanceState) {
		t.Fatalf("target mismatch error=%v", err)
	}
}

func validRetrievalMaintenanceStateRecord() retrievalMaintenanceStateRecord {
	now := time.Now().UTC()
	target := &adminv1.RetrievalMaintenanceTarget{EmbeddingDefinitionVersionId: "definition-1"}
	kind := adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION
	return retrievalMaintenanceStateRecord{
		Operation: &commonv1.LongRunningOperation{
			OperationId:   "operation-1",
			OperationType: kind.String(),
			Scope:         &commonv1.OperationScope{SpaceId: "space-1", DomainId: "domain-1"},
			Target:        maintenanceTargetToOperationTarget(target),
			State:         commonv1.OperationState_OPERATION_STATE_RUNNING,
			Cancellable:   true,
			CreateTime:    timestamppb.New(now),
			UpdateTime:    timestamppb.New(now),
		},
		Digest:   retrievalMaintenanceOperationDigest("space-1", "domain-1", kind, target),
		Kind:     kind,
		Target:   target,
		Sequence: 2,
	}
}

func writeMaintenanceStateJSON(t *testing.T, path string, value any) {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}
