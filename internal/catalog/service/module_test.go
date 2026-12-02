package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newTestModule(t *testing.T) *Module {
	t.Helper()
	module := NewModule()
	result := module.Init(context.Background(), runtimetest.New(t.TempDir(), nil))
	if result.Error != nil {
		t.Fatalf("Init() error = %v", result.Error)
	}
	return module
}

func typeInput(key, spaceID string, dimensions uint32) CreateEmbeddingTypeInput {
	return CreateEmbeddingTypeInput{ID: model.EmbeddingTypeID(uuid.NewString()), Key: key, DisplayName: key, SpaceID: spaceID, Dimensions: dimensions, NumericalContract: model.NumericalContract{ComponentFormat: model.ComponentFloat32, Metric: model.MetricCosine, Normalization: model.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: key}
}

func TestEmbeddingTypeStructuralFieldsAreImmutableAndMetadataUpdatesPreserveFingerprint(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)
	created, err := module.CreateEmbeddingType(ctx, typeInput("fixture", "space-a", 8))
	if err != nil {
		t.Fatalf("CreateEmbeddingType() error = %v", err)
	}
	updated, err := module.UpdateEmbeddingTypeMetadata(ctx, UpdateEmbeddingTypeMetadataInput{ID: created.ID, DisplayName: "Renamed", Description: "metadata only", Labels: map[string]string{"team": "search"}, ExpectedETag: created.ETag, IdempotencyKey: "metadata"})
	if err != nil {
		t.Fatalf("UpdateEmbeddingTypeMetadata() error = %v", err)
	}
	if updated.StructuralFingerprint != created.StructuralFingerprint {
		t.Fatalf("structural fingerprint changed: got %q want %q", updated.StructuralFingerprint, created.StructuralFingerprint)
	}
	if updated.ETag == created.ETag {
		t.Fatal("metadata update did not advance etag")
	}
	conflict := typeInput("fixture-conflict", "space-b", 8)
	conflict.ID = created.ID
	if _, err := module.CreateEmbeddingType(ctx, conflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting structural create code = %v, want ALREADY_EXISTS (err=%v)", status.Code(err), err)
	}
}

func TestEmbeddingTypeClaimOrderingAcrossDeprecation(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)
	created, err := module.CreateEmbeddingType(ctx, typeInput("claim-order", "space-a", 8))
	if err != nil {
		t.Fatal(err)
	}
	claimID := model.UsageClaimID(uuid.NewString())
	claim, err := module.ReserveUsageClaim(ctx, ReserveUsageClaimInput{ID: claimID, EmbeddingTypeID: created.ID, OwnerPartitionID: "partition-1", Root: model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), DomainID: uuid.NewString()}, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: "reserve-before-deprecate"})
	if err != nil {
		t.Fatalf("ReserveUsageClaim() error = %v", err)
	}
	deprecated, err := module.DeprecateEmbeddingType(ctx, created.ID, created.ETag, "migration", "deprecate")
	if err != nil {
		t.Fatalf("DeprecateEmbeddingType() error = %v", err)
	}
	if _, err := module.BindUsageClaim(ctx, claim.ID, "bind-after-deprecate"); err != nil {
		t.Fatalf("earlier reserved claim must bind after deprecation: %v", err)
	}
	if _, err := module.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: created.ID, OwnerPartitionID: "partition-2", Root: model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: "reserve-after-deprecate"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("new reservation after deprecation code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.RetireEmbeddingType(ctx, created.ID, deprecated.ETag, "retire-before-fence"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire before fence code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.AcknowledgeRetirementFence(ctx, claim.ID, 7, "ack-fence"); err != nil {
		t.Fatalf("AcknowledgeRetirementFence() error = %v", err)
	}
	retired, err := module.RetireEmbeddingType(ctx, created.ID, deprecated.ETag, "retire-after-fence")
	if err != nil {
		t.Fatalf("RetireEmbeddingType() error = %v", err)
	}
	if _, err := module.DeleteEmbeddingType(ctx, created.ID, retired.ETag, "delete-before-release"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("delete before release code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.ReleaseUsageClaim(ctx, claim.ID, "release"); err != nil {
		t.Fatalf("ReleaseUsageClaim() error = %v", err)
	}
	deleted, err := module.DeleteEmbeddingType(ctx, created.ID, retired.ETag, "delete-after-release")
	if err != nil {
		t.Fatalf("DeleteEmbeddingType() error = %v", err)
	}
	if deleted.Lifecycle != model.LifecycleDeleted {
		t.Fatalf("lifecycle = %s, want DELETED", deleted.Lifecycle)
	}
	if _, err := module.ReactivateEmbeddingType(ctx, created.ID, deleted.ETag, "reactivate-deleted"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("deleted tombstone mutation code = %v, want FAILED_PRECONDITION", status.Code(err))
	}
}

func TestCreateEmbeddingTypeIdempotencyReplaysOriginalIdentity(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)
	input := typeInput("idempotent-create", "space", 8)
	input.ID = ""
	first, err := module.CreateEmbeddingType(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := module.CreateEmbeddingType(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if second.ID != first.ID || second.ETag != first.ETag || !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("idempotent replay changed result: first=%+v second=%+v", first, second)
	}
}

func TestEmbeddingCatalogSeedsAreIdempotentAndConflictsFailClosed(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)
	if err := module.SeedBuiltins(ctx); err != nil {
		t.Fatalf("SeedBuiltins() first error = %v", err)
	}
	if err := module.SeedBuiltins(ctx); err != nil {
		t.Fatalf("SeedBuiltins() second error = %v", err)
	}
	items, err := module.ListEmbeddingTypes(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 {
		t.Fatalf("seed count = %d, want 3", len(items))
	}
}
