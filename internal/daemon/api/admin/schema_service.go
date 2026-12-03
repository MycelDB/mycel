package admin

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	clientv1 "github.com/myceldb/mycel/internal/gen/mycel/client/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	"github.com/myceldb/mycel/internal/schema/dsl"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type schemaPlanningManager interface {
	ValidateSchemaPlan(context.Context, graph.DomainID, string, *uint64) (schemaservice.SchemaPlan, error)
	PlanSchema(context.Context, graph.DomainID, string, *uint64) (schemaservice.SchemaPlan, error)
	ApplySchemaPlan(context.Context, graph.DomainID, string, string, uint64, string) (schemaservice.ApplySchemaPlanResult, error)
}

type AdminSchemaService struct {
	adminv1.UnimplementedAdminSchemaServiceServer
	schemas        schemaservice.Manager
	authorizer     OperatorAuthorizer
	domainResolver InferenceDomainResolver
}

func NewAdminSchemaService(schemas schemaservice.Manager) *AdminSchemaService {
	return &AdminSchemaService{schemas: schemas}
}

func (s *AdminSchemaService) WithAuthorizer(authorizer OperatorAuthorizer) *AdminSchemaService {
	s.authorizer = authorizer
	return s
}

func (s *AdminSchemaService) WithDomainResolver(resolver InferenceDomainResolver) *AdminSchemaService {
	s.domainResolver = resolver
	return s
}

func (s *AdminSchemaService) GetDomainSchema(ctx context.Context, req *adminv1.GetDomainSchemaRequest) (*adminv1.GetDomainSchemaResponse, error) {
	if _, err := principalFromContext(ctx); err != nil {
		return nil, err
	}
	domainID, err := uuid.Parse(req.GetDomainId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "domain_id must be a UUID")
	}
	if err := s.requireSchemaCapability(ctx, "schema.read", graph.DomainID(domainID)); err != nil {
		return nil, err
	}
	if err := s.schemas.EnsureLinearizableRead(ctx, graph.DomainID(domainID)); err != nil {
		return nil, mapAdminSchemaError(err)
	}
	value, err := s.schemas.GetDomainSchema(ctx, graph.DomainID(domainID))
	if err != nil {
		return nil, mapAdminSchemaError(err)
	}
	return &adminv1.GetDomainSchemaResponse{Gwl: value.SourceGWL}, nil
}

func (s *AdminSchemaService) DeleteDomainSchema(ctx context.Context, req *adminv1.DeleteDomainSchemaRequest) (*adminv1.DeleteDomainSchemaResponse, error) {
	if _, err := principalFromContext(ctx); err != nil {
		return nil, err
	}
	domainID, err := uuid.Parse(req.GetDomainId())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "domain_id must be a UUID")
	}
	if err := s.requireSchemaCapability(ctx, "schema.manage", graph.DomainID(domainID)); err != nil {
		return nil, err
	}
	if err := s.schemas.DeleteDomainSchema(ctx, graph.DomainID(domainID)); err != nil {
		return nil, mapAdminSchemaError(err)
	}
	return &adminv1.DeleteDomainSchemaResponse{}, nil
}

func (s *AdminSchemaService) ValidateSchema(ctx context.Context, req *adminv1.ValidateSchemaRequest) (*adminv1.ValidateSchemaResponse, error) {
	if _, err := principalFromContext(ctx); err != nil {
		return nil, err
	}
	planner, ok := s.schemas.(schemaPlanningManager)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "schema planning is unavailable")
	}
	domainID, err := schemaRequestDomainID(req.GetDomainId(), req.GetGwl())
	if err != nil {
		return nil, err
	}
	if err := s.requireSchemaCapability(ctx, "schema.read", domainID); err != nil {
		return nil, err
	}
	base, err := schemaBaseRevision(req.GetBaseRevision(), domainID)
	if err != nil {
		return nil, err
	}
	plan, err := planner.ValidateSchemaPlan(ctx, domainID, req.GetGwl(), base)
	if err != nil {
		return nil, mapAdminSchemaError(err)
	}
	response := &adminv1.ValidateSchemaResponse{Valid: len(plan.DependencyDiagnostics) == 0 && len(plan.AmbiguityDiagnostics) == 0, ValidatedRevision: schemaRevisionToProto(domainID, plan.BaseRevision), InputFingerprint: digestBytes(plan.InputFingerprint), EntityTypes: schemaEntitiesToProto(plan.Entities), ResolvedDependencies: schemaResolvedDependenciesToProto(plan.ResolvedDependencies), Diagnostics: schemaDiagnosticsToProto(append(append([]catalogmodel.ValidationDiagnostic(nil), plan.DependencyDiagnostics...), plan.AmbiguityDiagnostics...))}
	for _, diagnostic := range response.GetDiagnostics() {
		severity := "info"
		if diagnostic.GetSeverity() == commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_WARNING {
			severity = "warning"
		} else if diagnostic.GetSeverity() == commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_ERROR {
			severity = "error"
		}
		response.Issues = append(response.Issues, &clientv1.SchemaValidationIssue{Severity: severity, Path: diagnostic.GetPath(), Message: diagnostic.GetMessage()})
	}
	return response, nil
}

func (s *AdminSchemaService) PlanSchema(ctx context.Context, req *adminv1.PlanSchemaRequest) (*adminv1.PlanSchemaResponse, error) {
	if _, err := principalFromContext(ctx); err != nil {
		return nil, err
	}
	planner, ok := s.schemas.(schemaPlanningManager)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "schema planning is unavailable")
	}
	domainID, err := schemaRequestDomainID(req.GetDomainId(), req.GetGwl())
	if err != nil {
		return nil, err
	}
	if err := s.requireSchemaCapability(ctx, "schema.read", domainID); err != nil {
		return nil, err
	}
	base, err := schemaBaseRevision(req.GetBaseRevision(), domainID)
	if err != nil {
		return nil, err
	}
	plan, err := planner.PlanSchema(ctx, domainID, req.GetGwl(), base)
	if err != nil {
		return nil, mapAdminSchemaError(err)
	}
	return &adminv1.PlanSchemaResponse{Plan: schemaPlanToProto(plan)}, nil
}

func (s *AdminSchemaService) ApplySchema(ctx context.Context, req *adminv1.ApplySchemaRequest) (*adminv1.ApplySchemaResponse, error) {
	if _, err := principalFromContext(ctx); err != nil {
		return nil, err
	}
	planner, ok := s.schemas.(schemaPlanningManager)
	if !ok {
		return nil, status.Error(codes.FailedPrecondition, "schema planning is unavailable")
	}
	domainID, err := uuid.Parse(strings.TrimSpace(req.GetDomainId()))
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "domain_id must be a UUID")
	}
	if err := s.requireSchemaCapability(ctx, "schema.manage", graph.DomainID(domainID)); err != nil {
		return nil, err
	}
	base, err := schemaBaseRevision(req.GetExpectedBaseRevision(), graph.DomainID(domainID))
	if err != nil || base == nil {
		if err != nil {
			return nil, err
		}
		return nil, status.Error(codes.InvalidArgument, "expected_base_revision is required")
	}
	result, err := planner.ApplySchemaPlan(ctx, graph.DomainID(domainID), req.GetSchemaPlanId(), hex.EncodeToString(req.GetExpectedPlanFingerprint()), *base, req.GetIdempotencyKey())
	if err != nil {
		return nil, mapAdminSchemaError(err)
	}
	response := &adminv1.ApplySchemaResponse{SchemaPlanId: result.PlanID, SchemaRevision: schemaRevisionToProto(result.DomainID, result.Revision), ActiveSchemaFingerprint: digestBytes(result.ActiveSchemaFingerprint), ResolvedDependencies: schemaResolvedDependenciesToProto(result.ResolvedDependencies)}
	for _, identity := range result.CreatedResources {
		response.CreatedResources = append(response.CreatedResources, schemaResourceIdentityToProto(identity))
	}
	return response, nil
}

func (s *AdminSchemaService) requireSchemaCapability(ctx context.Context, capability string, domainID graph.DomainID) error {
	if s.authorizer == nil {
		return nil
	}
	principal, err := principalFromContext(ctx)
	if err != nil {
		return err
	}
	scope := principalservice.AccessScope{Type: "domain", DomainID: domainID.String()}
	if s.domainResolver != nil {
		domain, err := s.domainResolver.GetDomain(ctx, domainID.String())
		if err != nil {
			return status.Error(codes.FailedPrecondition, "domain scope could not be verified")
		}
		scope.SpaceID = domain.SpaceID.String()
	}
	if scoped, ok := s.authorizer.(interface {
		Authorize(context.Context, string, string, principalservice.AccessScope) error
	}); ok {
		return scoped.Authorize(ctx, principal.PrincipalID, capability, scope)
	}
	allowed, err := s.authorizer.HasCapability(ctx, principal.PrincipalID, capability)
	if err != nil {
		return status.Error(codes.Internal, "authorize schema operation: "+err.Error())
	}
	if !allowed {
		return status.Error(codes.PermissionDenied, "missing capability: "+capability)
	}
	return nil
}

func schemaRequestDomainID(rawDomainID, source string) (graph.DomainID, error) {
	if value := strings.TrimSpace(rawDomainID); value != "" {
		parsed, err := uuid.Parse(value)
		if err != nil {
			return uuid.Nil, status.Error(codes.InvalidArgument, "domain_id must be a UUID")
		}
		return graph.DomainID(parsed), nil
	}
	parsed, err := dsl.Parse(source)
	if err != nil || parsed.DomainID == uuid.Nil {
		return uuid.Nil, status.Error(codes.InvalidArgument, "domain_id is required")
	}
	return parsed.DomainID, nil
}

func schemaBaseRevision(value *commonv1.DomainRevision, domainID graph.DomainID) (*uint64, error) {
	if value == nil {
		return nil, nil
	}
	if value.GetConsistencyDomainId() != domainID.String() {
		return nil, status.Error(codes.InvalidArgument, "schema base revision consistency_domain_id must match domain_id")
	}
	revision := value.GetRevision()
	return &revision, nil
}

func schemaRevisionToProto(domainID graph.DomainID, revision uint64) *commonv1.DomainRevision {
	return &commonv1.DomainRevision{ConsistencyDomainId: domainID.String(), Revision: revision}
}

func schemaPlanToProto(plan schemaservice.SchemaPlan) *adminv1.SchemaPlan {
	mapped := &adminv1.SchemaPlan{SchemaPlanId: plan.ID, DomainId: plan.DomainID.String(), BaseRevision: schemaRevisionToProto(plan.DomainID, plan.BaseRevision), InputFingerprint: digestBytes(plan.InputFingerprint), StructuralFingerprint: digestBytes(plan.StructuralFingerprint), EntityTypes: schemaEntitiesToProto(plan.Entities), ResolvedDependencies: schemaResolvedDependenciesToProto(plan.ResolvedDependencies), DependencyDiagnostics: schemaDiagnosticsToProto(plan.DependencyDiagnostics), AmbiguityDiagnostics: schemaDiagnosticsToProto(plan.AmbiguityDiagnostics), DestructiveChangeDiagnostics: schemaDiagnosticsToProto(plan.DestructiveChangeDiagnostics), Applicable: plan.Applicable, CreateTime: timestamppb.New(plan.CreateTime), ExpireTime: timestamppb.New(plan.ExpireTime)}
	for _, value := range plan.ResolvedDefaults {
		mapped.ResolvedDefaults = append(mapped.ResolvedDefaults, &adminv1.SchemaResolvedDefault{Path: value.Path, Resource: schemaResourceIdentityToProto(value.Resource), StructuralFingerprint: digestBytes(value.StructuralFingerprint)})
	}
	for _, action := range plan.Actions {
		mapped.Actions = append(mapped.Actions, schemaActionToProto(action))
	}
	return mapped
}

func schemaEntitiesToProto(entities []schemaservice.PlannedSchemaEntity) []*adminv1.SchemaEntityTypePlan {
	out := make([]*adminv1.SchemaEntityTypePlan, 0, len(entities))
	for _, entity := range entities {
		kind := adminv1.SchemaEntityKind_SCHEMA_ENTITY_KIND_UNSPECIFIED
		if entity.Kind == schemaservice.SchemaPlanNode {
			kind = adminv1.SchemaEntityKind_SCHEMA_ENTITY_KIND_NODE
		} else if entity.Kind == schemaservice.SchemaPlanEdge {
			kind = adminv1.SchemaEntityKind_SCHEMA_ENTITY_KIND_EDGE
		}
		mapped := &adminv1.SchemaEntityTypePlan{EntityTypeId: entity.ID.String(), EntityKind: kind, Namespace: entity.Namespace, Name: entity.Name, PreviousNames: append([]string(nil), entity.PreviousNames...), StructuralFingerprint: digestBytes(entity.StructuralFingerprint)}
		for _, field := range entity.Fields {
			mapped.Fields = append(mapped.Fields, &adminv1.SchemaFieldPlan{FieldId: field.ID.String(), Namespace: field.Namespace, Name: field.Name, PreviousNames: append([]string(nil), field.PreviousNames...), ValueType: field.ValueType, Required: field.Required, DynamicFieldPromotion: field.DynamicFieldPromotion, PromotedDynamicPath: field.PromotedDynamicPath, StructuralFingerprint: digestBytes(field.StructuralFingerprint)})
		}
		out = append(out, mapped)
	}
	return out
}

func schemaActionToProto(action schemaservice.SchemaPlanAction) *adminv1.SchemaPlanAction {
	kind := adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_UNSPECIFIED
	switch action.Kind {
	case schemaservice.SchemaActionCreate:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_CREATE
	case schemaservice.SchemaActionUpdate:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_UPDATE
	case schemaservice.SchemaActionRename:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_RENAME
	case schemaservice.SchemaActionPromoteDynamicField:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_PROMOTE_DYNAMIC_FIELD
	case schemaservice.SchemaActionBackfill:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_BACKFILL
	case schemaservice.SchemaActionDeprecate:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_DEPRECATE
	case schemaservice.SchemaActionDelete:
		kind = adminv1.SchemaPlanActionKind_SCHEMA_PLAN_ACTION_KIND_DELETE
	}
	return &adminv1.SchemaPlanAction{Kind: kind, Path: action.Path, Target: schemaResourceIdentityToProto(action.Target), PreviousName: action.PreviousName, NextName: action.NextName, DynamicPath: action.DynamicPath, Destructive: action.Destructive, Diagnostics: schemaDiagnosticsToProto(action.Diagnostics)}
}

func schemaResolvedDependenciesToProto(values []catalogmodel.ResolvedDependency) []*commonv1.ResolvedDependency {
	out := make([]*commonv1.ResolvedDependency, 0, len(values))
	for _, value := range values {
		out = append(out, resolvedDependencyToProto(value))
	}
	return out
}

func schemaDiagnosticsToProto(values []catalogmodel.ValidationDiagnostic) []*commonv1.ValidationDiagnostic {
	out := make([]*commonv1.ValidationDiagnostic, 0, len(values))
	for _, value := range values {
		out = append(out, validationDiagnosticToProto(value))
	}
	return out
}

func schemaResourceIdentityToProto(value catalogmodel.ResourceIdentity) *commonv1.ResourceIdentity {
	return &commonv1.ResourceIdentity{ResourceType: value.ResourceType, ResourceId: value.ResourceID, VersionId: value.VersionID, Scope: &commonv1.ResourceScope{SpaceId: value.SpaceID, DomainId: value.DomainID}}
}

func mapAdminSchemaError(err error) error {
	if errors.Is(err, schemamodel.ErrNotFound) {
		return status.Error(codes.NotFound, "schema not found")
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, err.Error())
}
