package service

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	domaingraph "github.com/myceldb/mycel/internal/graph/model"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type retentionTransactionValidator struct {
	oldest int64
	active bool
}

func (*retentionTransactionValidator) ValidateTransactionActive(context.Context, sessionmodel.GraphTransaction) error {
	return nil
}
func (*retentionTransactionValidator) ValidateTransactionFinalized(context.Context, sessionmodel.GraphTransaction) error {
	return nil
}
func (v *retentionTransactionValidator) OldestActiveReadRevision(context.Context, string, string) (int64, bool, error) {
	return v.oldest, v.active, nil
}

func TestGraphRetentionPreservesNativeGenerationPin(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir()).WithHistoryRetentionRevisions(2)
	spaceID := uuid.NewString()
	domainID := uuid.New()
	node := domaingraph.Node{ID: uuid.New(), DomainID: domainID, Properties: map[string]any{"version": 1}}
	for revision := int64(0); revision < 3; revision++ {
		node.Properties["version"] = revision + 1
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: revision, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, fmt.Sprintf("retention-pin-%d", revision+1)); err != nil {
			t.Fatal(err)
		}
	}
	release, err := m.PinDomainRevision(ctx, spaceID, domainID.String(), 2)
	if err != nil {
		t.Fatal(err)
	}
	for revision := int64(3); revision < 5; revision++ {
		node.Properties["version"] = revision + 1
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: revision, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, fmt.Sprintf("retention-pin-%d", revision+1)); err != nil {
			t.Fatal(err)
		}
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	if watermark := store.RetentionWatermark(); watermark != 2 {
		t.Fatalf("pinned watermark=%d, want 2", watermark)
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	node.Properties["version"] = 6
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 5, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, "retention-pin-release"); err != nil {
		t.Fatal(err)
	}
	if watermark := store.RetentionWatermark(); watermark != 5 {
		t.Fatalf("released pin watermark=%d, want 5", watermark)
	}
}

func TestGraphRetentionPreservesActiveSnapshotThenAdvances(t *testing.T) {
	ctx := context.Background()
	m := newTestGraphRaftModule(t, ctx, t.TempDir()).WithHistoryRetentionRevisions(2)
	validator := &retentionTransactionValidator{oldest: 1, active: true}
	m.SetTransactionValidator(validator)
	spaceID := uuid.NewString()
	domainID := uuid.New()
	node := domaingraph.Node{ID: uuid.New(), DomainID: domainID, Properties: map[string]any{"version": 1}}
	for revision := int64(0); revision < 4; revision++ {
		node.Properties["version"] = revision + 1
		if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: revision, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, fmt.Sprintf("retention-active-%d", revision+1)); err != nil {
			t.Fatal(err)
		}
	}
	store, err := m.store(ctx, spaceID, domainID.String())
	if err != nil {
		t.Fatal(err)
	}
	if watermark := store.RetentionWatermark(); watermark != 1 {
		t.Fatalf("active snapshot watermark=%d, want 1", watermark)
	}
	validator.active = false
	node.Properties["version"] = 5
	if _, _, _, err := m.applyGraphCommitRecordCommand(ctx, graphCommitRecord{Version: 2, SpaceID: spaceID, DomainID: domainID.String(), BaseRevision: 4, PutNodes: []domaingraph.Node{node}, OperationCount: 1}, "retention-release"); err != nil {
		t.Fatal(err)
	}
	if watermark := store.RetentionWatermark(); watermark != 4 {
		t.Fatalf("released snapshot watermark=%d, want 4", watermark)
	}
}
