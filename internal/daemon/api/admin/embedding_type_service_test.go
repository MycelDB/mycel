package admin

import (
	"context"
	"testing"

	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestEmbeddingTypeAPIExposesOpaqueEtagAndLifecycle(t *testing.T) {
	ctx := context.Background()
	catalog := catalogservice.NewModule()
	if result := catalog.Init(ctx, runtimetest.New(t.TempDir(), nil)); !result.OK {
		t.Fatalf("catalog init: %#v", result)
	}
	svc := NewAdminInferenceService(nil, nil, fakeAuthorizer{allowed: true}).WithEmbeddingTypeCatalog(catalog)
	created, err := svc.CreateEmbeddingType(authenticatedContext(), &adminv1.CreateEmbeddingTypeRequest{Key: "fixture", DisplayName: "Fixture", SpaceId: "fixture/space/v1", Dimensions: 8, NumericalContract: &adminv1.EmbeddingNumericalContract{ComponentFormat: adminv1.EmbeddingComponentFormat_EMBEDDING_COMPONENT_FORMAT_FLOAT32, Metric: adminv1.EmbeddingMetric_EMBEDDING_METRIC_COSINE, Normalization: adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_NONE, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: "create-fixture"})
	if err != nil {
		t.Fatalf("CreateEmbeddingType() error = %v", err)
	}
	if len(created.GetEmbeddingType().GetEtag()) != 32 || len(created.GetEmbeddingType().GetStructuralFingerprint()) != 32 {
		t.Fatalf("etag/fingerprint lengths = %d/%d, want 32/32", len(created.GetEmbeddingType().GetEtag()), len(created.GetEmbeddingType().GetStructuralFingerprint()))
	}
	deprecated, err := svc.DeprecateEmbeddingType(authenticatedContext(), &adminv1.DeprecateEmbeddingTypeRequest{EmbeddingTypeId: created.GetEmbeddingType().GetEmbeddingTypeId(), Precondition: &commonv1.EtagPrecondition{Etag: created.GetEmbeddingType().GetEtag()}, IdempotencyKey: "deprecate-fixture"})
	if err != nil {
		t.Fatalf("DeprecateEmbeddingType() error = %v", err)
	}
	if deprecated.GetEmbeddingType().GetLifecycle() != commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DEPRECATED {
		t.Fatalf("lifecycle = %v, want DEPRECATED", deprecated.GetEmbeddingType().GetLifecycle())
	}
	if _, err := svc.UpdateEmbeddingTypeMetadata(authenticatedContext(), &adminv1.UpdateEmbeddingTypeMetadataRequest{EmbeddingTypeId: created.GetEmbeddingType().GetEmbeddingTypeId(), DisplayName: "stale", Precondition: &commonv1.EtagPrecondition{Etag: created.GetEmbeddingType().GetEtag()}, IdempotencyKey: "stale-metadata"}); status.Code(err) != codes.Aborted {
		t.Fatalf("stale etag code = %v, want ABORTED (err=%v)", status.Code(err), err)
	}
	listed, err := svc.ListEmbeddingTypes(authenticatedContext(), &adminv1.ListEmbeddingTypesRequest{Lifecycle: []commonv1.ResourceLifecycle{commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DEPRECATED}})
	if err != nil {
		t.Fatalf("ListEmbeddingTypes() error = %v", err)
	}
	if len(listed.GetEmbeddingTypes()) != 1 {
		t.Fatalf("deprecated list length = %d, want 1", len(listed.GetEmbeddingTypes()))
	}
	retired, err := svc.RetireEmbeddingType(authenticatedContext(), &adminv1.RetireEmbeddingTypeRequest{EmbeddingTypeId: created.GetEmbeddingType().GetEmbeddingTypeId(), Precondition: &commonv1.EtagPrecondition{Etag: deprecated.GetEmbeddingType().GetEtag()}, IdempotencyKey: "retire-fixture"})
	if err != nil {
		t.Fatalf("RetireEmbeddingType() error = %v", err)
	}
	operation := retired.GetOperation()
	if operation.GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED || operation.GetLogicalIntentRevision().GetConsistencyDomainId() != "system:embedding-catalog" || operation.GetLogicalIntentRevision().GetRevision() == 0 || operation.GetWatchCursor().GetEventSequence() != 2 || len(operation.GetWatchCursor().GetToken()) != 32 {
		t.Fatalf("retirement operation = %+v", operation)
	}
}
