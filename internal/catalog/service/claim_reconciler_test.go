package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/catalog/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeUsageClaimRootReader struct {
	roots map[model.UsageClaimID]model.LocalClaimTombstone
	errs  map[model.UsageClaimID]error
}

func (f *fakeUsageClaimRootReader) ReadUsageClaimRoot(_ context.Context, claim model.UsageClaim) (model.LocalClaimTombstone, error) {
	if err := f.errs[claim.ID]; err != nil {
		return model.LocalClaimTombstone{}, err
	}
	root, ok := f.roots[claim.ID]
	if !ok {
		return model.LocalClaimTombstone{}, status.Error(codes.NotFound, "claim root not found")
	}
	return root, nil
}

func TestClaimReconcilerRepairsBindReleaseAndMissingRoot(t *testing.T) {
	ctx := context.Background()
	catalog := newTestModule(t)
	typeItem, err := catalog.CreateEmbeddingType(ctx, typeInput("reconciler", uuid.NewString(), 8))
	if err != nil {
		t.Fatal(err)
	}
	rootIdentity := model.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	claim, err := catalog.ReserveUsageClaim(ctx, ReserveUsageClaimInput{EmbeddingTypeID: typeItem.ID, OwnerPartitionID: "partition-1", Root: rootIdentity, RootClass: model.ClaimRootDefinitionVersion, OperationIdentity: "claim-reconciler"})
	if err != nil {
		t.Fatal(err)
	}
	reader := &fakeUsageClaimRootReader{roots: map[model.UsageClaimID]model.LocalClaimTombstone{claim.ID: {UsageClaimID: string(claim.ID), EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Root: rootIdentity, State: model.LocalClaimBound}}, errs: map[model.UsageClaimID]error{claim.ID: status.Error(codes.Unavailable, "partition leader unavailable")}}
	reconciler := NewClaimReconciler(ClaimReconcilerConfig{Enabled: true}, catalog, reader)
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	reserved, err := catalog.GetUsageClaim(ctx, claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if reserved.State != model.ClaimReserved {
		t.Fatalf("transiently unavailable claim=%+v", reserved)
	}
	delete(reader.errs, claim.ID)
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	bound, err := catalog.GetUsageClaim(ctx, claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if bound.State != model.ClaimBound {
		t.Fatalf("bound claim=%+v", bound)
	}
	local := reader.roots[claim.ID]
	local.State = model.LocalClaimAbandoned
	reader.roots[claim.ID] = local
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	released, err := catalog.GetUsageClaim(ctx, claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if released.State != model.ClaimReleased {
		t.Fatalf("released claim=%+v", released)
	}
	local.State = model.LocalClaimBound
	reader.roots[claim.ID] = local
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	contradiction, err := catalog.GetUsageClaim(ctx, claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if contradiction.State != model.ClaimUnresolved || contradiction.Diagnostic == "" {
		t.Fatalf("contradictory claim=%+v", contradiction)
	}
	delete(reader.roots, claim.ID)
	if err := reconciler.RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	missing, err := catalog.GetUsageClaim(ctx, claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if missing.State != model.ClaimUnresolved || missing.Diagnostic != "authoritative usage claim root is missing" {
		t.Fatalf("missing-root claim=%+v", missing)
	}
	currentType, err := catalog.GetEmbeddingType(ctx, typeItem.ID)
	if err != nil {
		t.Fatal(err)
	}
	deprecated, err := catalog.DeprecateEmbeddingType(ctx, currentType.ID, currentType.ETag, "verify unresolved retirement fence", "reconciler-deprecate")
	if err != nil {
		t.Fatal(err)
	}
	_, retirement, err := catalog.RequestRetireEmbeddingType(ctx, deprecated.ID, deprecated.ETag, "reconciler-retire")
	if err != nil {
		t.Fatal(err)
	}
	if retirement.State != model.CatalogOperationWaitingForConfirmation || retirement.Diagnostic == "" {
		t.Fatalf("retirement operation=%+v", retirement)
	}
}
