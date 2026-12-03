package admin

import (
	"testing"

	"github.com/google/uuid"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"github.com/myceldb/mycel/internal/schema/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAdminSchemaPlanApplyIsRevisionBound(t *testing.T) {
	manager := schemaservice.NewManager(storage.NewMemoryStore())
	service := NewAdminSchemaService(manager)
	domainID := uuid.NewString()
	source := `schema "Fixture" version "1" mode strict domain ` + domainID + `
node Document {
  title: string required
}
`
	validated, err := service.ValidateSchema(authenticatedContext(), &adminv1.ValidateSchemaRequest{DomainId: domainID, Gwl: source})
	if err != nil {
		t.Fatal(err)
	}
	if !validated.GetValid() || validated.GetValidatedRevision().GetRevision() != 0 || len(validated.GetInputFingerprint()) != 32 || len(validated.GetEntityTypes()) != 1 {
		t.Fatalf("validation = %+v", validated)
	}
	planned, err := service.PlanSchema(authenticatedContext(), &adminv1.PlanSchemaRequest{DomainId: domainID, Gwl: source, BaseRevision: &commonv1.DomainRevision{ConsistencyDomainId: domainID, Revision: 0}})
	if err != nil {
		t.Fatal(err)
	}
	plan := planned.GetPlan()
	if !plan.GetApplicable() || plan.GetSchemaPlanId() == "" || len(plan.GetStructuralFingerprint()) != 32 || plan.GetExpireTime() == nil {
		t.Fatalf("plan = %+v", plan)
	}
	wrongDomainID := uuid.NewString()
	if _, err := service.ApplySchema(authenticatedContext(), &adminv1.ApplySchemaRequest{DomainId: wrongDomainID, SchemaPlanId: plan.GetSchemaPlanId(), ExpectedPlanFingerprint: plan.GetStructuralFingerprint(), ExpectedBaseRevision: &commonv1.DomainRevision{ConsistencyDomainId: wrongDomainID, Revision: 0}, IdempotencyKey: "wrong-domain"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("wrong-domain precondition code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	applied, err := service.ApplySchema(authenticatedContext(), &adminv1.ApplySchemaRequest{DomainId: domainID, SchemaPlanId: plan.GetSchemaPlanId(), ExpectedPlanFingerprint: plan.GetStructuralFingerprint(), ExpectedBaseRevision: plan.GetBaseRevision(), IdempotencyKey: "apply"})
	if err != nil {
		t.Fatal(err)
	}
	if applied.GetSchemaRevision().GetRevision() != 1 || len(applied.GetActiveSchemaFingerprint()) != 32 || len(applied.GetCreatedResources()) == 0 {
		t.Fatalf("apply = %+v", applied)
	}
	replayed, err := service.ApplySchema(authenticatedContext(), &adminv1.ApplySchemaRequest{DomainId: domainID, SchemaPlanId: plan.GetSchemaPlanId(), ExpectedPlanFingerprint: plan.GetStructuralFingerprint(), ExpectedBaseRevision: plan.GetBaseRevision(), IdempotencyKey: "apply"})
	if err != nil || replayed.GetSchemaRevision().GetRevision() != applied.GetSchemaRevision().GetRevision() {
		t.Fatalf("replay = %+v, %v", replayed, err)
	}
}

func TestSchemaActionToProtoMapsPromotionAndBackfill(t *testing.T) {
	for internal, expected := range map[schemaservice.SchemaPlanActionKind]adminv1.SchemaPlanActionKind{
		schemaservice.SchemaActionPromoteDynamicField: adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_PROMOTE_DYNAMIC_FIELD,
		schemaservice.SchemaActionBackfill:            adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_BACKFILL,
	} {
		mapped := schemaActionToProto(schemaservice.SchemaPlanAction{Kind: internal, DynamicPath: "properties.summary"})
		if mapped.GetKind() != expected || mapped.GetDynamicPath() != "properties.summary" {
			t.Fatalf("schemaActionToProto(%s)=%+v", internal, mapped)
		}
	}
}

func TestAdminSchemaPlanRejectsMismatchedConsistencyDomain(t *testing.T) {
	manager := schemaservice.NewManager(storage.NewMemoryStore())
	service := NewAdminSchemaService(manager)
	domainID := uuid.NewString()
	_, err := service.PlanSchema(authenticatedContext(), &adminv1.PlanSchemaRequest{DomainId: domainID, Gwl: `schema "Fixture" version "1" mode strict domain ` + domainID, BaseRevision: &commonv1.DomainRevision{ConsistencyDomainId: uuid.NewString(), Revision: 0}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("mismatched consistency domain code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
}
