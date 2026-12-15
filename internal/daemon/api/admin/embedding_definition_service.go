package admin

import (
	"context"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	capEmbeddingDefinitionRead   = "embedding.definition.read"
	capEmbeddingDefinitionManage = "embedding.definition.manage"
)

var embeddingDefinitionVersionNamespace = uuid.MustParse("1d6de843-71b8-5f2a-9924-bac84f9a8c6d")

func (s *AdminInferenceService) CreateEmbeddingDefinition(ctx context.Context, req *adminv1.CreateEmbeddingDefinitionRequest) (*adminv1.CreateEmbeddingDefinitionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionManage, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.CreateEmbeddingDefinition(ctx, schemaservice.CreateEmbeddingDefinitionInput{Scope: scope, ID: definition.ID(req.GetEmbeddingDefinitionId()), Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateEmbeddingDefinitionResponse{EmbeddingDefinition: definitionToProto(item)}, nil
}

func (s *AdminInferenceService) GetEmbeddingDefinition(ctx context.Context, req *adminv1.GetEmbeddingDefinitionRequest) (*adminv1.GetEmbeddingDefinitionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.GetEmbeddingDefinition(ctx, scope, definition.ID(req.GetEmbeddingDefinitionId()))
	if err != nil {
		return nil, err
	}
	return &adminv1.GetEmbeddingDefinitionResponse{EmbeddingDefinition: definitionToProto(item)}, nil
}

func (s *AdminInferenceService) ListEmbeddingDefinitions(ctx context.Context, req *adminv1.ListEmbeddingDefinitionsRequest) (*adminv1.ListEmbeddingDefinitionsResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	items, err := catalog.ListEmbeddingDefinitions(ctx, scope, req.GetIncludeDeleted())
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListEmbeddingDefinitionsResponse{NextPageToken: next}
	for _, item := range page {
		response.EmbeddingDefinitions = append(response.EmbeddingDefinitions, definitionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateEmbeddingDefinitionVersion(ctx context.Context, req *adminv1.CreateEmbeddingDefinitionVersionRequest) (*adminv1.CreateEmbeddingDefinitionVersionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionManage, access); err != nil {
		return nil, err
	}
	domainCatalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	typeCatalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	versionID := strings.TrimSpace(req.GetEmbeddingDefinitionVersionId())
	if versionID == "" {
		if key := strings.TrimSpace(req.GetIdempotencyKey()); key != "" {
			versionID = uuid.NewSHA1(embeddingDefinitionVersionNamespace, []byte(scope.DomainID.String()+"\x00"+req.GetEmbeddingDefinitionId()+"\x00"+key)).String()
		} else {
			versionID = uuid.NewString()
		}
	}
	bindings := make([]definition.FieldBinding, 0, len(req.GetFieldBindings()))
	for _, binding := range req.GetFieldBindings() {
		bindings = append(bindings, definition.FieldBinding{BindingID: binding.GetBindingId(), OutputName: binding.GetOutputName(), Order: binding.GetOrder(), Source: definition.SourceSelector{ValueKind: sourceValueKindFromProto(binding.GetSource().GetValueKind()), EntityTypeID: binding.GetSource().GetEntityTypeId(), FieldID: binding.GetSource().GetFieldId(), DynamicPath: binding.GetSource().GetDynamicPath(), Subpath: binding.GetSource().GetSubpath(), Cardinality: sourceCardinalityFromProto(binding.GetSource().GetCardinality()), Required: binding.GetSource().GetRequired()}})
	}
	parameters, err := catalogParametersFromProto(req.GetParameters())
	if err != nil {
		return nil, err
	}
	typeItem, err := typeCatalog.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()))
	if err != nil {
		return nil, err
	}
	operationIdentity := strings.Join([]string{"embedding-definition-version", scope.DomainID.String(), versionID}, ":")
	provisional := schemaservice.CreateEmbeddingDefinitionVersionInput{Scope: scope, DefinitionID: definition.ID(req.GetEmbeddingDefinitionId()), ID: definition.VersionID(versionID), EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, EmbeddingTypeUsageClaimID: "provisional", GenerationMode: generationModeFromProto(req.GetGenerationMode()), FieldBindings: bindings, ManagedGenerationProfileVersionID: req.GetManagedGenerationProfileVersionId(), QueryInferenceProfileVersionID: req.GetQueryInferenceProfileVersionId(), BudgetPolicyVersionID: req.GetBudgetPolicyVersionId(), ResolvedParameters: parameters, DefinitionExpectedETag: etagFromProto(req.GetDefinitionPrecondition()), IdempotencyKey: req.GetIdempotencyKey()}
	if err := schemaservice.ValidateEmbeddingDefinitionVersionInput(provisional); err != nil {
		return nil, err
	}
	claim, err := typeCatalog.ReserveUsageClaim(ctx, catalogserviceReserveInput(typeItem, domainCatalog.CatalogOwnerPartitionID(scope.DomainID), req.GetEmbeddingDefinitionId(), versionID, operationIdentity, scope))
	if err != nil {
		return nil, err
	}
	provisional.EmbeddingTypeUsageClaimID = string(claim.ID)
	item, err := domainCatalog.CreateEmbeddingDefinitionVersion(ctx, provisional)
	if err != nil {
		if definitiveCatalogRejection(err) {
			tombstone := catalogmodel.LocalClaimTombstone{UsageClaimID: string(claim.ID), EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Root: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: req.GetEmbeddingDefinitionId(), VersionID: versionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}, Diagnostic: err.Error()}
			if tombstoneErr := domainCatalog.RecordAbandonedEmbeddingDefinitionClaim(ctx, scope, tombstone, "abandon:"+operationIdentity); tombstoneErr == nil {
				_, _ = typeCatalog.ReleaseUsageClaim(ctx, claim.ID, "release-abandoned:"+operationIdentity)
			}
		}
		return nil, err
	}
	if _, err := typeCatalog.BindUsageClaim(ctx, claim.ID, "bind:"+operationIdentity); err != nil {
		return nil, err
	}
	return &adminv1.CreateEmbeddingDefinitionVersionResponse{EmbeddingDefinitionVersion: definitionVersionToProto(item)}, nil
}

func (s *AdminInferenceService) GetEmbeddingDefinitionVersion(ctx context.Context, req *adminv1.GetEmbeddingDefinitionVersionRequest) (*adminv1.GetEmbeddingDefinitionVersionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.GetEmbeddingDefinitionVersion(ctx, scope, definition.VersionID(req.GetEmbeddingDefinitionVersionId()))
	if err != nil {
		return nil, err
	}
	return &adminv1.GetEmbeddingDefinitionVersionResponse{EmbeddingDefinitionVersion: definitionVersionToProto(item)}, nil
}

func (s *AdminInferenceService) ListEmbeddingDefinitionVersions(ctx context.Context, req *adminv1.ListEmbeddingDefinitionVersionsRequest) (*adminv1.ListEmbeddingDefinitionVersionsResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	items, err := catalog.ListEmbeddingDefinitionVersions(ctx, scope, definition.ID(req.GetEmbeddingDefinitionId()))
	if err != nil {
		return nil, err
	}
	allowed := map[catalogmodel.Lifecycle]bool{}
	for _, lifecycle := range req.GetLifecycle() {
		if mapped := embeddingLifecycleFromProto(lifecycle); mapped != "" {
			allowed[mapped] = true
		}
	}
	filtered := items[:0]
	for _, item := range items {
		if len(allowed) == 0 || allowed[item.Lifecycle] {
			filtered = append(filtered, item)
		}
	}
	page, next, err := paginateAdminInference(filtered, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListEmbeddingDefinitionVersionsResponse{NextPageToken: next}
	for _, item := range page {
		response.EmbeddingDefinitionVersions = append(response.EmbeddingDefinitionVersions, definitionVersionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) ActivateEmbeddingDefinitionVersion(ctx context.Context, req *adminv1.ActivateEmbeddingDefinitionVersionRequest) (*adminv1.ActivateEmbeddingDefinitionVersionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionManage, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	parent, item, err := catalog.ActivateEmbeddingDefinitionVersion(ctx, scope, definition.VersionID(req.GetEmbeddingDefinitionVersionId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ActivateEmbeddingDefinitionVersionResponse{EmbeddingDefinition: definitionToProto(parent), EmbeddingDefinitionVersion: definitionVersionToProto(item)}, nil
}

func (s *AdminInferenceService) DeprecateEmbeddingDefinitionVersion(ctx context.Context, req *adminv1.DeprecateEmbeddingDefinitionVersionRequest) (*adminv1.DeprecateEmbeddingDefinitionVersionResponse, error) {
	item, err := s.setDefinitionVersionLifecycle(ctx, req.GetScope(), req.GetEmbeddingDefinitionVersionId(), catalogmodel.LifecycleDeprecated, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeprecateEmbeddingDefinitionVersionResponse{EmbeddingDefinitionVersion: definitionVersionToProto(item)}, nil
}

func (s *AdminInferenceService) ReactivateEmbeddingDefinitionVersion(ctx context.Context, req *adminv1.ReactivateEmbeddingDefinitionVersionRequest) (*adminv1.ReactivateEmbeddingDefinitionVersionResponse, error) {
	item, err := s.setDefinitionVersionLifecycle(ctx, req.GetScope(), req.GetEmbeddingDefinitionVersionId(), catalogmodel.LifecycleActive, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ReactivateEmbeddingDefinitionVersionResponse{EmbeddingDefinitionVersion: definitionVersionToProto(item)}, nil
}

func (s *AdminInferenceService) RetireEmbeddingDefinitionVersion(ctx context.Context, req *adminv1.RetireEmbeddingDefinitionVersionRequest) (*adminv1.RetireEmbeddingDefinitionVersionResponse, error) {
	item, err := s.setDefinitionVersionLifecycle(ctx, req.GetScope(), req.GetEmbeddingDefinitionVersionId(), catalogmodel.LifecycleRetired, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.RetireEmbeddingDefinitionVersionResponse{Operation: completedDomainCatalogOperation("embedding_definition_version.retire", "embedding_definition", string(item.DefinitionID), string(item.ID), req.GetIdempotencyKey(), item.DomainID, item.UpdateRevision, item.UpdateTime)}, nil
}

func (s *AdminInferenceService) DeleteEmbeddingDefinition(ctx context.Context, req *adminv1.DeleteEmbeddingDefinitionRequest) (*adminv1.DeleteEmbeddingDefinitionResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionManage, access); err != nil {
		return nil, err
	}
	domainCatalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	typeCatalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, tombstones, err := domainCatalog.DeleteEmbeddingDefinition(ctx, scope, definition.ID(req.GetEmbeddingDefinitionId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	for _, tombstone := range tombstones {
		if _, err := typeCatalog.ReleaseUsageClaim(ctx, catalogmodel.UsageClaimID(tombstone.UsageClaimID), "release-deleted:"+tombstone.UsageClaimID); err != nil {
			return nil, err
		}
	}
	return &adminv1.DeleteEmbeddingDefinitionResponse{Operation: completedDomainCatalogOperation("embedding_definition.delete", "embedding_definition", string(item.ID), "", req.GetIdempotencyKey(), item.DomainID, item.UpdateRevision, item.UpdateTime)}, nil
}

func (s *AdminInferenceService) ListEmbeddingDefinitionUsage(ctx context.Context, req *adminv1.ListEmbeddingDefinitionUsageRequest) (*adminv1.ListEmbeddingDefinitionUsageResponse, error) {
	scope, access, err := domainCatalogScopeFromProto(req.GetScope())
	if err != nil {
		return nil, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionRead, access); err != nil {
		return nil, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return nil, err
	}
	items, err := catalog.ListEmbeddingDefinitionUsage(ctx, scope, definition.ID(req.GetEmbeddingDefinitionId()), definition.VersionID(req.GetEmbeddingDefinitionVersionId()))
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListEmbeddingDefinitionUsageResponse{NextPageToken: next}
	for _, item := range page {
		response.Usage = append(response.Usage, usageReferenceToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) setDefinitionVersionLifecycle(ctx context.Context, rawScope *commonv1.ResourceScope, rawID string, target catalogmodel.Lifecycle, precondition *commonv1.EtagPrecondition, idempotencyKey string) (definition.Version, error) {
	scope, access, err := domainCatalogScopeFromProto(rawScope)
	if err != nil {
		return definition.Version{}, err
	}
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingDefinitionManage, access); err != nil {
		return definition.Version{}, err
	}
	catalog, err := s.requireDomainCatalog()
	if err != nil {
		return definition.Version{}, err
	}
	return catalog.SetEmbeddingDefinitionVersionLifecycle(ctx, scope, definition.VersionID(rawID), target, etagFromProto(precondition), idempotencyKey)
}

func definitiveCatalogRejection(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition:
		return true
	default:
		return false
	}
}

func catalogserviceReserveInput(item catalogmodel.EmbeddingType, ownerPartitionID, definitionID, versionID, operationIdentity string, scope schemaservice.DomainCatalogScope) catalogservice.ReserveUsageClaimInput {
	return catalogservice.ReserveUsageClaimInput{EmbeddingTypeID: item.ID, OwnerPartitionID: ownerPartitionID, Root: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: definitionID, VersionID: versionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID.String()}, RootClass: catalogmodel.ClaimRootDefinitionVersion, OperationIdentity: operationIdentity}
}
