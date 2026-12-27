package service

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	storesemantic "github.com/myceldb/mycel/internal/semantic/storage"
	domainspace "github.com/myceldb/mycel/internal/space/model"
	"github.com/myceldb/mycel/internal/wal"
)

func TestWALMaintenanceCompactHistorySkipsNoopAndPersistsRealCompaction(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	spaceID := domainspace.SpaceID(uuid.New())
	maintenanceDir := filepath.Join(root, "graphs", spaceID.String(), "semantic", "maintenance")
	inner := storesemantic.NewMaintenanceManager()
	if err := inner.Init(ctx, maintenanceDir, spaceID); err != nil {
		t.Fatal(err)
	}
	manager, err := wal.Open(ctx, wal.Options{Dir: filepath.Join(root, "wal"), SegmentBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = manager.Close() }()
	module := NewModule()
	module.dataDir = root
	module.wal = manager
	module.maintenanceManagers = map[domainspace.SpaceID]storesemantic.MaintenanceManager{spaceID: inner}
	maintenance := &walMaintenanceManager{inner: inner, module: module, spaceID: spaceID}
	input := storesemantic.CompactHistoryInput{MaxRetainedEvents: 16, MaxRetainedCompletedWork: 8}
	if err := maintenance.CompactHistory(ctx, input); err != nil {
		t.Fatalf("no-op compaction error = %v", err)
	}
	if got := manager.LastCommittedLSN(); got != 0 {
		t.Fatalf("no-op compaction wrote WAL LSN %d, want none", got)
	}

	domainID := graphmodel.DomainID(uuid.New())
	for revision := uint64(1); revision <= 2; revision++ {
		if _, err := inner.AppendGraphDirtyEvent(ctx, domainsemantic.GraphDirtyEvent{TxnID: uuid.New(), GraphRevision: revision, SpaceID: spaceID, DomainIDs: []graphmodel.DomainID{domainID}, CommittedAt: time.Now().UTC()}); err != nil {
			t.Fatalf("append event at revision %d: %v", revision, err)
		}
	}
	if err := maintenance.CompactHistory(ctx, input); err != nil {
		t.Fatalf("real compaction error = %v", err)
	}
	if got := manager.LastCommittedLSN(); got == 0 {
		t.Fatal("real compaction did not write a WAL record")
	}
	events, err := inner.ListGraphDirtyEvents(ctx)
	if err != nil || len(events) != 1 || events[0].GraphRevision != 2 {
		t.Fatalf("events after real compaction=%+v err=%v, want latest revision only", events, err)
	}
	lastLSN := manager.LastCommittedLSN()
	if err := maintenance.CompactHistory(ctx, input); err != nil {
		t.Fatalf("repeated no-op compaction error = %v", err)
	}
	if got := manager.LastCommittedLSN(); got != lastLSN {
		t.Fatalf("repeated no-op compaction advanced WAL from %d to %d", lastLSN, got)
	}
}

func TestReplicatedMaintenanceWorkMutationsAreDeterministic(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	managers := []storesemantic.MaintenanceManager{storesemantic.NewMaintenanceManager(), storesemantic.NewMaintenanceManager()}
	locations := []string{t.TempDir(), t.TempDir()}
	for i, manager := range managers {
		if err := manager.Init(ctx, locations[i], spaceID); err != nil {
			t.Fatalf("init manager %d: %v", i, err)
		}
	}
	at := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	item := prepareWorkItemMutation(domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: graphmodel.DomainID(uuid.New()), SemanticRuleID: domainsemantic.SemanticRuleID(uuid.New()), EmbeddingBindingKey: "search", TargetNodeID: graphmodel.NodeID(uuid.New()), FirstGraphRevision: 7, LastGraphRevision: 7}, at)
	applyAll := func(kind string, payload any) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		for i, manager := range managers {
			if err := applyMaintenanceMutation(ctx, manager, maintenanceMutationRecord{Kind: kind, SpaceID: spaceID, Payload: raw}); err != nil {
				t.Fatalf("apply %s to manager %d: %v", kind, i, err)
			}
		}
	}
	assertEqual := func(stage string) []domainsemantic.SemanticDirtyWorkItem {
		t.Helper()
		left, err := managers[0].ListDirtyWorkItems(ctx)
		if err != nil {
			t.Fatal(err)
		}
		right, err := managers[1].ListDirtyWorkItems(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(left, right) {
			t.Fatalf("%s diverged: left=%+v right=%+v", stage, left, right)
		}
		leftLog, err := os.ReadFile(filepath.Join(locations[0], "work", "work-000001.ksem"))
		if err != nil {
			t.Fatal(err)
		}
		rightLog, err := os.ReadFile(filepath.Join(locations[1], "work", "work-000001.ksem"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(leftLog, rightLog) {
			t.Fatalf("%s durable work logs diverged", stage)
		}
		return left
	}
	applyAll("work.upsert", item)
	items := assertEqual("upsert")
	if len(items) != 1 || items[0].ID != item.ID || items[0].CreatedAt != at || items[0].UpdatedAt != at {
		t.Fatalf("proposal identity was not preserved: %+v", items)
	}
	claimAt := at.Add(time.Minute)
	applyAll("work.claim", storesemantic.ClaimReadyWorkInput{Now: claimAt, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker"})
	items = assertEqual("claim")
	if items[0].Status != domainsemantic.SemanticDirtyWorkStatusRunning || items[0].Attempts != 1 {
		t.Fatalf("claim was not replicated: %+v", items[0])
	}
	failedAt := claimAt.Add(time.Second)
	applyAll("work.fail", struct {
		ID      uuid.UUID                 `json:"id"`
		Failure storesemantic.WorkFailure `json:"failure"`
	}{item.ID, storesemantic.WorkFailure{FailedAt: failedAt, Retryable: true, Generation: items[0].Generation, Message: "retry"}})
	assertEqual("retryable failure")
	secondClaimAt := claimAt.Add(2 * time.Minute)
	applyAll("work.claim", storesemantic.ClaimReadyWorkInput{Now: secondClaimAt, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker"})
	items = assertEqual("second claim")
	if items[0].Attempts != 2 {
		t.Fatalf("replicated attempt count=%d, want 2", items[0].Attempts)
	}
	completedAt := secondClaimAt.Add(time.Second)
	applyAll("work.complete", struct {
		ID     uuid.UUID                `json:"id"`
		Result storesemantic.WorkResult `json:"result"`
	}{item.ID, storesemantic.WorkResult{CompletedAt: completedAt, Generation: items[0].Generation}})
	items = assertEqual("completion")
	if items[0].Status != domainsemantic.SemanticDirtyWorkStatusComplete || items[0].CompletedAt == nil || !items[0].CompletedAt.Equal(completedAt) {
		t.Fatalf("completion was not replicated: %+v", items[0])
	}
}
