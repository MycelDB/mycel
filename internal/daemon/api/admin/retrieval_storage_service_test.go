package admin

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	retrievalstorage "github.com/myceldb/mycel/internal/retrieval/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type storageAPIInspector struct {
	inspection retrievalstorage.Inspection
}

func (i storageAPIInspector) Inspect(context.Context, retrievalstorage.Scope) (retrievalstorage.Inspection, error) {
	return i.inspection, nil
}

func newStorageAPITestService(t *testing.T) (*AdminRetrievalStorageService, *maintenanceTestSpaces, [32]byte) {
	t.Helper()
	digest := sha256.Sum256([]byte("inventory"))
	scope := retrievalstorage.Scope{SpaceID: "space-1", DomainID: "domain-1"}
	storage, err := retrievalstorage.NewService(retrievalstorage.ServiceOptions{Inspector: storageAPIInspector{inspection: retrievalstorage.Inspection{Scope: scope, Revision: 9, InventoryDigest: digest, Items: []retrievalstorage.InventoryItem{{ItemID: "item-1", Scope: scope, Classification: retrievalstorage.ClassificationRebuildableDerived, Kind: retrievalstorage.ItemKindLexicalGeneration, State: retrievalstorage.ItemStateHealthy, Regenerable: true}}, InspectTime: time.Unix(100, 0).UTC()}}})
	if err != nil {
		t.Fatal(err)
	}
	spaces := &maintenanceTestSpaces{}
	service, err := NewAdminRetrievalStorageService(storage, spaces, []byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	return service, spaces, digest
}

func TestRetrievalStorageInspectPlanAndValidateApply(t *testing.T) {
	service, spaces, digest := newStorageAPITestService(t)
	ctx := maintenanceTestContext()
	inspection, err := service.InspectRetrievalStorage(ctx, &adminv1.InspectRetrievalStorageRequest{Scope: maintenanceTestScope()})
	if err != nil {
		t.Fatal(err)
	}
	if inspection.GetInspection().GetInspectedRevision().GetRevision() != 9 || len(inspection.GetInspection().GetItems()) != 1 {
		t.Fatalf("unexpected inspection: %+v", inspection.GetInspection())
	}
	planResponse, err := service.PlanRetrievalStorageAction(ctx, &adminv1.PlanRetrievalStorageActionRequest{Scope: maintenanceTestScope(), Action: adminv1.RetrievalStorageAction_RETRIEVAL_STORAGE_ACTION_VALIDATE, InventoryDigest: digest[:]})
	if err != nil {
		t.Fatal(err)
	}
	plan := planResponse.GetPlan()
	if !plan.GetApplicable() || len(plan.GetConfirmationToken()) == 0 {
		t.Fatalf("unexpected plan: %+v", plan)
	}
	apply := &adminv1.ApplyRetrievalStorageActionRequest{Scope: maintenanceTestScope(), PlanId: plan.GetPlanId(), PlanDigest: plan.GetPlanDigest(), ConfirmationToken: plan.GetConfirmationToken(), IdempotencyKey: "apply-1"}
	first, err := service.ApplyRetrievalStorageAction(ctx, apply)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.ApplyRetrievalStorageAction(ctx, apply)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetOperation().GetOperationId() != second.GetOperation().GetOperationId() || first.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
		t.Fatalf("unexpected operations: first=%+v second=%+v", first.GetOperation(), second.GetOperation())
	}
	spaces.mu.Lock()
	defer spaces.mu.Unlock()
	if len(spaces.capabilities) != 4 || spaces.capabilities[0] != "retrieval.storage.inspect" || spaces.capabilities[1] != "retrieval.storage.inspect" || spaces.capabilities[2] != "retrieval.storage.apply" || spaces.capabilities[3] != "retrieval.storage.apply" {
		t.Fatalf("unexpected capabilities: %v", spaces.capabilities)
	}
}

func TestRetrievalStorageApplyRejectsConstructedConfirmationWithStructuredReason(t *testing.T) {
	service, _, digest := newStorageAPITestService(t)
	planResponse, err := service.PlanRetrievalStorageAction(maintenanceTestContext(), &adminv1.PlanRetrievalStorageActionRequest{Scope: maintenanceTestScope(), Action: adminv1.RetrievalStorageAction_RETRIEVAL_STORAGE_ACTION_VALIDATE, InventoryDigest: digest[:]})
	if err != nil {
		t.Fatal(err)
	}
	plan := planResponse.GetPlan()
	_, err = service.ApplyRetrievalStorageAction(maintenanceTestContext(), &adminv1.ApplyRetrievalStorageActionRequest{Scope: maintenanceTestScope(), PlanId: plan.GetPlanId(), PlanDigest: plan.GetPlanDigest(), ConfirmationToken: []byte("constructed"), IdempotencyKey: "apply-1"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unexpected code: %v", err)
	}
	st, _ := status.FromError(err)
	found := false
	for _, detail := range st.Details() {
		if value, ok := detail.(*commonv1.MycelErrorDetail); ok && value.GetReason() == "STORAGE_CONFIRMATION_REQUIRED" && value.GetStorageCompatibility().GetPlanId() == plan.GetPlanId() {
			found = true
		}
	}
	if !found {
		t.Fatalf("structured storage detail is missing: %v", st.Details())
	}
}

func TestRetrievalStorageListPageTokenBindsFilters(t *testing.T) {
	service, _, digest := newStorageAPITestService(t)
	ctx := maintenanceTestContext()
	for _, key := range []string{"apply-1", "apply-2"} {
		planResponse, err := service.PlanRetrievalStorageAction(ctx, &adminv1.PlanRetrievalStorageActionRequest{Scope: maintenanceTestScope(), Action: adminv1.RetrievalStorageAction_RETRIEVAL_STORAGE_ACTION_VALIDATE, InventoryDigest: digest[:]})
		if err != nil {
			t.Fatal(err)
		}
		plan := planResponse.GetPlan()
		if _, err := service.ApplyRetrievalStorageAction(ctx, &adminv1.ApplyRetrievalStorageActionRequest{Scope: maintenanceTestScope(), PlanId: plan.GetPlanId(), PlanDigest: plan.GetPlanDigest(), ConfirmationToken: plan.GetConfirmationToken(), IdempotencyKey: key}); err != nil {
			t.Fatal(err)
		}
	}
	first, err := service.ListRetrievalStorageOperations(ctx, &adminv1.ListRetrievalStorageOperationsRequest{Scope: maintenanceTestScope(), PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.GetOperations()) != 1 || first.GetNextPageToken() == "" {
		t.Fatalf("unexpected first page: %+v", first)
	}
	_, err = service.ListRetrievalStorageOperations(ctx, &adminv1.ListRetrievalStorageOperationsRequest{Scope: maintenanceTestScope(), Action: []adminv1.RetrievalStorageAction{adminv1.RetrievalStorageAction_RETRIEVAL_STORAGE_ACTION_VALIDATE}, PageSize: 1, PageToken: first.GetNextPageToken()})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected filter-bound page token rejection, got %v", err)
	}
}
