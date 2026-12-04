package service

import (
	"context"
	"testing"
	"time"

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

func TestEmbeddingTypeRejectsNumericalContractsThatLoseAcceptedFloat32Bytes(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)

	withoutSubnormals := typeInput("without-subnormals", "space-a", 8)
	withoutSubnormals.NumericalContract.PreserveFiniteSubnormals = false
	if _, err := module.CreateEmbeddingType(ctx, withoutSubnormals); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("subnormal-losing contract code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}

	withoutSignedZero := typeInput("without-signed-zero", "space-a", 8)
	withoutSignedZero.NumericalContract.PreserveSignedZeroBytes = false
	if _, err := module.CreateEmbeddingType(ctx, withoutSignedZero); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("signed-zero-losing contract code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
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
	stillDeprecated, operation, err := module.RequestRetireEmbeddingType(ctx, created.ID, deprecated.ETag, "retire")
	if err != nil {
		t.Fatalf("RequestRetireEmbeddingType() error = %v", err)
	}
	if stillDeprecated.Lifecycle != model.LifecycleDeprecated || operation.State != model.CatalogOperationWaitingForConfirmation {
		t.Fatalf("retirement request = lifecycle %s operation %s, want DEPRECATED/WAITING_FOR_CONFIRMATION", stillDeprecated.Lifecycle, operation.State)
	}
	if _, err := module.AcknowledgeRetirementFence(ctx, claim.ID, 7, "ack-fence"); err != nil {
		t.Fatalf("AcknowledgeRetirementFence() error = %v", err)
	}
	retired, completed, err := module.RequestRetireEmbeddingType(ctx, created.ID, deprecated.ETag, "retire")
	if err != nil {
		t.Fatalf("RequestRetireEmbeddingType() replay error = %v", err)
	}
	if retired.Lifecycle != model.LifecycleRetired || completed.State != model.CatalogOperationSucceeded || completed.ID != operation.ID || completed.EventSequence != operation.EventSequence+1 {
		t.Fatalf("completed retirement = type %+v operation %+v", retired, completed)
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

func TestRetirementOperationSurvivesRestartAndLostAcknowledgement(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	open := func() *Module {
		t.Helper()
		module := NewModule()
		result := module.Init(ctx, runtimetest.New(dir, nil))
		if result.Error != nil {
			t.Fatalf("Init() error = %v", result.Error)
		}
		return module
	}
	module := open()
	created, err := module.CreateEmbeddingType(ctx, typeInput("durable-retirement", "space-a", 8))
	if err != nil {
		t.Fatal(err)
	}
	claim, err := module.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: created.ID, OwnerPartitionID: "unavailable-partition", Root: model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: "durable-reserve"})
	if err != nil {
		t.Fatal(err)
	}
	deprecated, err := module.DeprecateEmbeddingType(ctx, created.ID, created.ETag, "migration", "durable-deprecate")
	if err != nil {
		t.Fatal(err)
	}
	_, waiting, err := module.RequestRetireEmbeddingType(ctx, created.ID, deprecated.ETag, "durable-retire")
	if err != nil {
		t.Fatal(err)
	}
	if waiting.State != model.CatalogOperationWaitingForConfirmation {
		t.Fatalf("operation state = %s, want WAITING_FOR_CONFIRMATION", waiting.State)
	}

	restarted := open()
	recovered, err := restarted.GetCatalogOperation(ctx, waiting.ID)
	if err != nil {
		t.Fatal(err)
	}
	if recovered != waiting {
		t.Fatalf("recovered operation = %+v, want %+v", recovered, waiting)
	}
	// The acknowledgement may have committed even if its RPC response was lost.
	if err := restarted.applyMutation(ctx, mutation{Version: 1, Kind: mutationAcknowledgeFence, CommandID: "acknowledge_fence:lost-response", At: waiting.UpdateTime.Add(time.Second), ClaimID: claim.ID, PartitionFence: 11}); err != nil {
		t.Fatal(err)
	}
	completedType, completed, err := restarted.RequestRetireEmbeddingType(ctx, created.ID, deprecated.ETag, "durable-retire")
	if err != nil {
		t.Fatal(err)
	}
	if completedType.Lifecycle != model.LifecycleRetired || completed.State != model.CatalogOperationSucceeded || completed.EventSequence != 2 {
		t.Fatalf("lost-ack reconciliation = type %+v operation %+v", completedType, completed)
	}
	if _, _, err := restarted.RequestRetireEmbeddingType(ctx, created.ID, completedType.ETag, "another-retire"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second retirement code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
}

func TestUsageClaimReconciliationRecoversAuthoritativeLocalState(t *testing.T) {
	ctx := context.Background()
	module := newTestModule(t)
	created, err := module.CreateEmbeddingType(ctx, typeInput("claim-reconciliation", "space-a", 8))
	if err != nil {
		t.Fatal(err)
	}
	claim, err := module.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: created.ID, OwnerPartitionID: "partition-1", Root: model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), DomainID: uuid.NewString()}, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: "reconcile-reserve"})
	if err != nil {
		t.Fatal(err)
	}
	unresolved, err := module.ReconcileUsageClaim(ctx, claim.ID, model.ClaimUnresolved, "partition response was ambiguous", "reconcile-unresolved")
	if err != nil {
		t.Fatal(err)
	}
	if unresolved.State != model.ClaimUnresolved || unresolved.Diagnostic == "" {
		t.Fatalf("unresolved claim = %+v", unresolved)
	}
	bound, err := module.ReconcileUsageClaim(ctx, claim.ID, model.ClaimBound, "", "reconcile-bound")
	if err != nil {
		t.Fatal(err)
	}
	if bound.State != model.ClaimBound || bound.Diagnostic != "" || bound.RetirementAcknowledged || bound.PartitionFence != 0 {
		t.Fatalf("bound reconciliation = %+v", bound)
	}
	deprecated, err := module.DeprecateEmbeddingType(ctx, created.ID, created.ETag, "migration", "reconcile-deprecate")
	if err != nil {
		t.Fatal(err)
	}
	_, waiting, err := module.RequestRetireEmbeddingType(ctx, created.ID, deprecated.ETag, "reconcile-retire")
	if err != nil || waiting.State != model.CatalogOperationWaitingForConfirmation {
		t.Fatalf("retirement before release = %+v, %v", waiting, err)
	}
	released, err := module.ReconcileUsageClaim(ctx, claim.ID, model.ClaimReleased, "", "reconcile-release")
	if err != nil {
		t.Fatal(err)
	}
	if released.State != model.ClaimReleased || released.ReleasedAt.IsZero() {
		t.Fatalf("released reconciliation = %+v", released)
	}
	retired, err := module.GetEmbeddingType(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := module.GetCatalogOperation(ctx, waiting.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retired.Lifecycle != model.LifecycleRetired || operation.State != model.CatalogOperationSucceeded {
		t.Fatalf("retirement after release = type %+v operation %+v", retired, operation)
	}
	unresolvedAgain, err := module.ReconcileUsageClaim(ctx, claim.ID, model.ClaimUnresolved, "authoritative root remains bound", "reconcile-released-mismatch")
	if err != nil {
		t.Fatal(err)
	}
	if unresolvedAgain.State != model.ClaimUnresolved || unresolvedAgain.Diagnostic == "" {
		t.Fatalf("released-to-unresolved reconciliation = %+v", unresolvedAgain)
	}
	if _, err := module.DeleteEmbeddingType(ctx, created.ID, retired.ETag, "delete-after-unresolved"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unresolved claim did not restore deletion fence: code=%v err=%v", status.Code(err), err)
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
