package admin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/clustering/backend"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	graph "github.com/myceldb/mycel/internal/graph/model"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	capEmbeddingTypeRead   = "embedding.type.read"
	capEmbeddingTypeManage = "embedding.type.manage"
)

var embeddingTypeOperationNamespace = uuid.MustParse("a44af837-2780-50ab-a20d-920653432c4f")

func (s *AdminInferenceService) CreateEmbeddingType(ctx context.Context, req *adminv1.CreateEmbeddingTypeRequest) (*adminv1.CreateEmbeddingTypeResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	contract, err := embeddingNumericalContractFromProto(req.GetNumericalContract())
	if err != nil {
		return nil, err
	}
	created, err := catalog.CreateEmbeddingType(ctx, catalogservice.CreateEmbeddingTypeInput{ID: catalogmodel.EmbeddingTypeID(strings.TrimSpace(req.GetEmbeddingTypeId())), Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), SpaceID: req.GetSpaceId(), Dimensions: req.GetDimensions(), NumericalContract: contract, Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateEmbeddingTypeResponse{EmbeddingType: embeddingTypeToProto(created)}, nil
}

func (s *AdminInferenceService) GetEmbeddingType(ctx context.Context, req *adminv1.GetEmbeddingTypeRequest) (*adminv1.GetEmbeddingTypeResponse, error) {
	return readEmbeddingCatalog(ctx, s, req, new(adminv1.GetEmbeddingTypeResponse), backend.EmbeddingCatalogGet, s.getEmbeddingType)
}

func (s *AdminInferenceService) getEmbeddingType(ctx context.Context, req *adminv1.GetEmbeddingTypeRequest) (*adminv1.GetEmbeddingTypeResponse, error) {
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(strings.TrimSpace(req.GetEmbeddingTypeId())))
	if err != nil {
		return nil, err
	}
	return &adminv1.GetEmbeddingTypeResponse{EmbeddingType: embeddingTypeToProto(item)}, nil
}

func (s *AdminInferenceService) ListEmbeddingTypes(ctx context.Context, req *adminv1.ListEmbeddingTypesRequest) (*adminv1.ListEmbeddingTypesResponse, error) {
	return readEmbeddingCatalog(ctx, s, req, new(adminv1.ListEmbeddingTypesResponse), backend.EmbeddingCatalogList, s.listEmbeddingTypes)
}

func (s *AdminInferenceService) listEmbeddingTypes(ctx context.Context, req *adminv1.ListEmbeddingTypesRequest) (*adminv1.ListEmbeddingTypesResponse, error) {
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	items, err := catalog.ListEmbeddingTypes(ctx, req.GetIncludeDeleted())
	if err != nil {
		return nil, err
	}
	allowed := map[catalogmodel.Lifecycle]bool{}
	for _, lifecycle := range req.GetLifecycle() {
		if value := embeddingLifecycleFromProto(lifecycle); value != "" {
			allowed[value] = true
		}
	}
	filtered := make([]catalogmodel.EmbeddingType, 0, len(items))
	for _, item := range items {
		if len(allowed) > 0 && !allowed[item.Lifecycle] {
			continue
		}
		filtered = append(filtered, item)
	}
	start, err := parsePageToken(req.GetPageToken())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if start > len(filtered) {
		return nil, status.Error(codes.InvalidArgument, "page_token is beyond the embedding type result set")
	}
	end := start + normalizePageSize(req.GetPageSize())
	if end > len(filtered) {
		end = len(filtered)
	}
	response := &adminv1.ListEmbeddingTypesResponse{EmbeddingTypes: make([]*adminv1.EmbeddingType, 0, end-start)}
	for _, item := range filtered[start:end] {
		response.EmbeddingTypes = append(response.EmbeddingTypes, embeddingTypeToProto(item))
	}
	if end < len(filtered) {
		response.NextPageToken = strconv.Itoa(end)
	}
	return response, nil
}

func (s *AdminInferenceService) UpdateEmbeddingTypeMetadata(ctx context.Context, req *adminv1.UpdateEmbeddingTypeMetadataRequest) (*adminv1.UpdateEmbeddingTypeMetadataResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.UpdateEmbeddingTypeMetadata(ctx, catalogservice.UpdateEmbeddingTypeMetadataInput{ID: catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), ExpectedETag: etagFromProto(req.GetPrecondition()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.UpdateEmbeddingTypeMetadataResponse{EmbeddingType: embeddingTypeToProto(item)}, nil
}

func (s *AdminInferenceService) DeprecateEmbeddingType(ctx context.Context, req *adminv1.DeprecateEmbeddingTypeRequest) (*adminv1.DeprecateEmbeddingTypeResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.DeprecateEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()), etagFromProto(req.GetPrecondition()), req.GetReason(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeprecateEmbeddingTypeResponse{EmbeddingType: embeddingTypeToProto(item)}, nil
}

func (s *AdminInferenceService) ReactivateEmbeddingType(ctx context.Context, req *adminv1.ReactivateEmbeddingTypeRequest) (*adminv1.ReactivateEmbeddingTypeResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.ReactivateEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ReactivateEmbeddingTypeResponse{EmbeddingType: embeddingTypeToProto(item)}, nil
}

func (s *AdminInferenceService) RetireEmbeddingType(ctx context.Context, req *adminv1.RetireEmbeddingTypeRequest) (*adminv1.RetireEmbeddingTypeResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	_, operation, err := catalog.RequestRetireEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.RetireEmbeddingTypeResponse{Operation: catalogOperationToProto(operation)}, nil
}

func (s *AdminInferenceService) DeleteEmbeddingType(ctx context.Context, req *adminv1.DeleteEmbeddingTypeRequest) (*adminv1.DeleteEmbeddingTypeResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.DeleteEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeleteEmbeddingTypeResponse{Operation: completedEmbeddingTypeOperation("embedding_type.delete", item, req.GetIdempotencyKey())}, nil
}

func (s *AdminInferenceService) ListEmbeddingTypeUsageClaims(ctx context.Context, req *adminv1.ListEmbeddingTypeUsageClaimsRequest) (*adminv1.ListEmbeddingTypeUsageClaimsResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeRead, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	claims, err := catalog.ListUsageClaimsForRead(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()))
	if err != nil {
		return nil, err
	}
	allowed := map[catalogmodel.ClaimState]bool{}
	for _, state := range req.GetState() {
		if value := claimStateFromProto(state); value != "" {
			allowed[value] = true
		}
	}
	filtered := make([]catalogmodel.UsageClaim, 0, len(claims))
	for _, claim := range claims {
		if req.GetOwnerPartitionId() != "" && claim.OwnerPartitionID != req.GetOwnerPartitionId() {
			continue
		}
		if len(allowed) > 0 && !allowed[claim.State] {
			continue
		}
		filtered = append(filtered, claim)
	}
	start, err := parsePageToken(req.GetPageToken())
	if err != nil || start > len(filtered) {
		return nil, status.Error(codes.InvalidArgument, "invalid page_token")
	}
	end := start + normalizePageSize(req.GetPageSize())
	if end > len(filtered) {
		end = len(filtered)
	}
	response := &adminv1.ListEmbeddingTypeUsageClaimsResponse{UsageClaims: make([]*adminv1.EmbeddingTypeUsageClaim, 0, end-start)}
	for _, claim := range filtered[start:end] {
		response.UsageClaims = append(response.UsageClaims, usageClaimToProto(claim))
	}
	if end < len(filtered) {
		response.NextPageToken = strconv.Itoa(end)
	}
	return response, nil
}

func (s *AdminInferenceService) ReconcileEmbeddingTypeUsageClaims(ctx context.Context, req *adminv1.ReconcileEmbeddingTypeUsageClaimsRequest) (*adminv1.ReconcileEmbeddingTypeUsageClaimsResponse, error) {
	if _, err := s.requireInferenceCapability(ctx, capEmbeddingTypeManage, principalservice.AccessScope{Type: "system"}); err != nil {
		return nil, err
	}
	idempotencyKey := strings.TrimSpace(req.GetIdempotencyKey())
	if idempotencyKey == "" {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key is required")
	}
	catalog, err := s.requireEmbeddingTypeCatalog()
	if err != nil {
		return nil, err
	}
	item, err := catalog.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(req.GetEmbeddingTypeId()))
	if err != nil {
		return nil, err
	}
	claims, err := catalog.ListUsageClaims(ctx, item.ID)
	if err != nil {
		return nil, err
	}
	partitionFilter := map[string]bool{}
	for _, partitionID := range req.GetOwnerPartitionIds() {
		if partitionID = strings.TrimSpace(partitionID); partitionID != "" {
			partitionFilter[partitionID] = true
		}
	}
	blocked := false
	for _, claim := range claims {
		if len(partitionFilter) > 0 && !partitionFilter[claim.OwnerPartitionID] {
			continue
		}
		target, diagnostic := s.reconcileEmbeddingTypeUsageClaimRoot(ctx, item, claim)
		if target == catalogmodel.ClaimUnresolved {
			blocked = true
		}
		if claim.State == target && (target != catalogmodel.ClaimUnresolved || claim.Diagnostic == diagnostic) {
			continue
		}
		operationIdentity := strings.Join([]string{idempotencyKey, string(claim.ID), string(target)}, ":")
		if _, err := catalog.ReconcileUsageClaim(ctx, claim.ID, target, diagnostic, operationIdentity); err != nil {
			return nil, err
		}
	}
	if blocked {
		return nil, status.Error(codes.FailedPrecondition, "embedding type usage claim reconciliation remains blocked")
	}
	item, err = catalog.GetEmbeddingType(ctx, item.ID)
	if err != nil {
		return nil, err
	}
	return &adminv1.ReconcileEmbeddingTypeUsageClaimsResponse{Operation: completedEmbeddingTypeOperation("embedding_type.reconcile_claims", item, idempotencyKey)}, nil
}

func (s *AdminInferenceService) reconcileEmbeddingTypeUsageClaimRoot(ctx context.Context, item catalogmodel.EmbeddingType, claim catalogmodel.UsageClaim) (catalogmodel.ClaimState, string) {
	local, err := s.getLocalEmbeddingTypeUsageClaim(ctx, claim)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return catalogmodel.ClaimUnresolved, "authoritative usage claim root is missing"
		}
		return catalogmodel.ClaimUnresolved, "authoritative usage claim root could not be verified"
	}
	if local.UsageClaimID != string(claim.ID) || local.EmbeddingTypeID != string(claim.EmbeddingTypeID) || local.EmbeddingTypeFingerprint != claim.EmbeddingTypeFingerprint || local.Root != claim.Root {
		return catalogmodel.ClaimUnresolved, "authoritative usage claim root does not match the global claim"
	}
	switch local.State {
	case catalogmodel.LocalClaimBound:
		if claim.State == catalogmodel.ClaimReleased {
			return catalogmodel.ClaimUnresolved, "global usage claim was released while its authoritative root remains bound"
		}
		if item.Lifecycle != catalogmodel.LifecycleActive && item.Lifecycle != catalogmodel.LifecycleDeprecated {
			return catalogmodel.ClaimUnresolved, "authoritative usage claim root remains bound after embedding type retirement"
		}
		return catalogmodel.ClaimBound, ""
	case catalogmodel.LocalClaimAbandoned, catalogmodel.LocalClaimDeleted:
		return catalogmodel.ClaimReleased, ""
	default:
		return catalogmodel.ClaimUnresolved, "authoritative usage claim root has an invalid state"
	}
}

func (s *AdminInferenceService) getLocalEmbeddingTypeUsageClaim(ctx context.Context, claim catalogmodel.UsageClaim) (catalogmodel.LocalClaimTombstone, error) {
	switch claim.RootClass {
	case catalogmodel.ClaimRootDefinitionVersion:
		if claim.Root.ResourceType != "embedding_definition_version" || s.domainCatalog == nil {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "embedding definition claim authority is unavailable")
		}
		domainID, err := uuid.Parse(strings.TrimSpace(claim.Root.DomainID))
		if err != nil || strings.TrimSpace(claim.Root.SpaceID) == "" {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "embedding definition claim scope is invalid")
		}
		return s.domainCatalog.GetEmbeddingDefinitionClaim(ctx, schemaservice.DomainCatalogScope{SpaceID: claim.Root.SpaceID, DomainID: graph.DomainID(domainID)}, string(claim.ID))
	case catalogmodel.ClaimRootInferenceProfileVersion:
		if claim.Root.ResourceType != "inference_profile_version" {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "inference profile claim root is invalid")
		}
		authority, ok := s.inference.(interface {
			GetInferenceProfileClaim(context.Context, domaininference.ResourceScope, string) (catalogmodel.LocalClaimTombstone, error)
		})
		if !ok || authority == nil {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "inference profile claim authority is unavailable")
		}
		return authority.GetInferenceProfileClaim(ctx, domaininference.ResourceScope{SpaceID: claim.Root.SpaceID, DomainID: claim.Root.DomainID}, string(claim.ID))
	default:
		return catalogmodel.LocalClaimTombstone{}, status.Error(codes.FailedPrecondition, "usage claim root reconciliation is unsupported")
	}
}

func (s *AdminInferenceService) requireEmbeddingTypeCatalog() (*catalogservice.Module, error) {
	if s.embeddingTypeCatalog == nil {
		return nil, status.Error(codes.FailedPrecondition, "embedding type catalog is not configured")
	}
	return s.embeddingTypeCatalog, nil
}

func embeddingNumericalContractFromProto(input *adminv1.EmbeddingNumericalContract) (catalogmodel.NumericalContract, error) {
	if input == nil {
		return catalogmodel.NumericalContract{}, status.Error(codes.InvalidArgument, "numerical_contract is required")
	}
	contract := catalogmodel.NumericalContract{PreserveFiniteSubnormals: input.GetPreserveFiniteSubnormals(), PreserveSignedZeroBytes: input.GetPreserveSignedZeroBytes(), UnitL2Tolerance: input.GetUnitL2Tolerance()}
	switch input.GetComponentFormat() {
	case adminv1.EmbeddingComponentFormat_EMBEDDING_COMPONENT_FORMAT_FLOAT32:
		contract.ComponentFormat = catalogmodel.ComponentFloat32
	default:
		return catalogmodel.NumericalContract{}, status.Error(codes.InvalidArgument, "unsupported embedding component format")
	}
	switch input.GetMetric() {
	case adminv1.EmbeddingMetric_EMBEDDING_METRIC_COSINE:
		contract.Metric = catalogmodel.MetricCosine
	case adminv1.EmbeddingMetric_EMBEDDING_METRIC_INNER_PRODUCT:
		contract.Metric = catalogmodel.MetricInnerProduct
	case adminv1.EmbeddingMetric_EMBEDDING_METRIC_SQUARED_L2:
		contract.Metric = catalogmodel.MetricSquaredL2
	default:
		return catalogmodel.NumericalContract{}, status.Error(codes.InvalidArgument, "embedding metric is required")
	}
	switch input.GetNormalization() {
	case adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_NONE:
		contract.Normalization = catalogmodel.NormalizationNone
	case adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_UNIT_L2:
		contract.Normalization = catalogmodel.NormalizationUnitL2
	default:
		return catalogmodel.NumericalContract{}, status.Error(codes.InvalidArgument, "embedding normalization is required")
	}
	return contract, nil
}

func embeddingTypeToProto(item catalogmodel.EmbeddingType) *adminv1.EmbeddingType {
	return &adminv1.EmbeddingType{EmbeddingTypeId: string(item.ID), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, SpaceId: item.SpaceID, Dimensions: item.Dimensions, NumericalContract: &adminv1.EmbeddingNumericalContract{ComponentFormat: adminv1.EmbeddingComponentFormat_EMBEDDING_COMPONENT_FORMAT_FLOAT32, Metric: embeddingMetricToProto(item.NumericalContract.Metric), Normalization: embeddingNormalizationToProto(item.NumericalContract.Normalization), PreserveFiniteSubnormals: item.NumericalContract.PreserveFiniteSubnormals, PreserveSignedZeroBytes: item.NumericalContract.PreserveSignedZeroBytes, UnitL2Tolerance: item.NumericalContract.UnitL2Tolerance}, StructuralFingerprint: digestBytes(item.StructuralFingerprint), Lifecycle: embeddingLifecycleToProto(item.Lifecycle), Readiness: commonv1.ResourceReadiness_RESOURCE_READINESS_READY, Etag: digestBytes(item.ETag), Labels: cloneStringMap(item.Labels), CreateTime: timestampOrNil(item.CreatedAt), UpdateTime: timestampOrNil(item.UpdatedAt), DeleteTime: timestampOrNil(item.DeletedAt)}
}

func usageClaimToProto(claim catalogmodel.UsageClaim) *adminv1.EmbeddingTypeUsageClaim {
	result := &adminv1.EmbeddingTypeUsageClaim{UsageClaimId: string(claim.ID), EmbeddingTypeId: string(claim.EmbeddingTypeID), EmbeddingTypeFingerprint: digestBytes(claim.EmbeddingTypeFingerprint), OwnerPartitionId: claim.OwnerPartitionID, RootResource: &commonv1.ResourceIdentity{ResourceType: claim.Root.ResourceType, ResourceId: claim.Root.ResourceID, VersionId: claim.Root.VersionID, Scope: &commonv1.ResourceScope{SpaceId: claim.Root.SpaceID, DomainId: claim.Root.DomainID}}, RootClass: claimRootClassToProto(claim.RootClass), State: claimStateToProto(claim.State), OperationIdentity: claim.OperationIdentity, PartitionFence: claim.PartitionFence, RetirementAcknowledged: claim.RetirementAcknowledged, CreateTime: timestampOrNil(claim.CreatedAt), BindTime: timestampOrNil(claim.BoundAt), ReleaseTime: timestampOrNil(claim.ReleasedAt), UpdateTime: timestampOrNil(claim.UpdatedAt)}
	if claim.Diagnostic != "" {
		result.Diagnostics = []*commonv1.ValidationDiagnostic{{Code: "USAGE_CLAIM_UNRESOLVED", Severity: commonv1.DiagnosticSeverity_DIAGNOSTIC_SEVERITY_ERROR, Message: claim.Diagnostic}}
	}
	return result
}

func embeddingMetricToProto(value catalogmodel.Metric) adminv1.EmbeddingMetric {
	switch value {
	case catalogmodel.MetricCosine:
		return adminv1.EmbeddingMetric_EMBEDDING_METRIC_COSINE
	case catalogmodel.MetricInnerProduct:
		return adminv1.EmbeddingMetric_EMBEDDING_METRIC_INNER_PRODUCT
	case catalogmodel.MetricSquaredL2:
		return adminv1.EmbeddingMetric_EMBEDDING_METRIC_SQUARED_L2
	default:
		return adminv1.EmbeddingMetric_EMBEDDING_METRIC_UNSPECIFIED
	}
}

func embeddingNormalizationToProto(value catalogmodel.Normalization) adminv1.EmbeddingNormalization {
	if value == catalogmodel.NormalizationUnitL2 {
		return adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_UNIT_L2
	}
	if value == catalogmodel.NormalizationNone {
		return adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_NONE
	}
	return adminv1.EmbeddingNormalization_EMBEDDING_NORMALIZATION_UNSPECIFIED
}

func embeddingLifecycleToProto(value catalogmodel.Lifecycle) commonv1.ResourceLifecycle {
	switch value {
	case catalogmodel.LifecycleActive:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_ACTIVE
	case catalogmodel.LifecycleDeprecated:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DEPRECATED
	case catalogmodel.LifecycleRetired:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_RETIRED
	case catalogmodel.LifecycleDeleted:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DELETED
	default:
		return commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_UNSPECIFIED
	}
}

func embeddingLifecycleFromProto(value commonv1.ResourceLifecycle) catalogmodel.Lifecycle {
	switch value {
	case commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_ACTIVE:
		return catalogmodel.LifecycleActive
	case commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DEPRECATED:
		return catalogmodel.LifecycleDeprecated
	case commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_RETIRED:
		return catalogmodel.LifecycleRetired
	case commonv1.ResourceLifecycle_RESOURCE_LIFECYCLE_DELETED:
		return catalogmodel.LifecycleDeleted
	default:
		return ""
	}
}

func claimStateToProto(value catalogmodel.ClaimState) adminv1.EmbeddingTypeUsageClaimState {
	switch value {
	case catalogmodel.ClaimReserved:
		return adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_RESERVED
	case catalogmodel.ClaimBound:
		return adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_BOUND
	case catalogmodel.ClaimReleased:
		return adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_RELEASED
	case catalogmodel.ClaimUnresolved:
		return adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_UNRESOLVED
	default:
		return adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_UNSPECIFIED
	}
}

func claimStateFromProto(value adminv1.EmbeddingTypeUsageClaimState) catalogmodel.ClaimState {
	switch value {
	case adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_RESERVED:
		return catalogmodel.ClaimReserved
	case adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_BOUND:
		return catalogmodel.ClaimBound
	case adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_RELEASED:
		return catalogmodel.ClaimReleased
	case adminv1.EmbeddingTypeUsageClaimState_EMBEDDING_TYPE_USAGE_CLAIM_STATE_UNRESOLVED:
		return catalogmodel.ClaimUnresolved
	default:
		return ""
	}
}

func claimRootClassToProto(value catalogmodel.ClaimRootClass) adminv1.EmbeddingTypeClaimRootClass {
	switch value {
	case catalogmodel.ClaimRootDefinitionVersion:
		return adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_DEFINITION_VERSION
	case catalogmodel.ClaimRootIndexVersion:
		return adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_INDEX_VERSION
	case catalogmodel.ClaimRootInferenceProfileVersion:
		return adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_INFERENCE_PROFILE_VERSION
	case catalogmodel.ClaimRootStandaloneCollection:
		return adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_STANDALONE_COLLECTION_VERSION
	default:
		return adminv1.EmbeddingTypeClaimRootClass_EMBEDDING_TYPE_CLAIM_ROOT_CLASS_UNSPECIFIED
	}
}

func etagFromProto(precondition *commonv1.EtagPrecondition) string {
	if precondition == nil || len(precondition.GetEtag()) == 0 {
		return ""
	}
	return hex.EncodeToString(precondition.GetEtag())
}

func digestBytes(value string) []byte {
	raw, err := hex.DecodeString(value)
	if err != nil {
		return []byte(value)
	}
	return raw
}

func catalogOperationToProto(operation catalogmodel.CatalogOperation) *commonv1.LongRunningOperation {
	state := commonv1.OperationState_OPERATION_STATE_UNSPECIFIED
	completed := uint64(0)
	switch operation.State {
	case catalogmodel.CatalogOperationPending:
		state = commonv1.OperationState_OPERATION_STATE_PENDING
	case catalogmodel.CatalogOperationWaitingForConfirmation:
		state = commonv1.OperationState_OPERATION_STATE_WAITING_FOR_CONFIRMATION
	case catalogmodel.CatalogOperationSucceeded:
		state = commonv1.OperationState_OPERATION_STATE_SUCCEEDED
		completed = 1
	case catalogmodel.CatalogOperationFailed:
		state = commonv1.OperationState_OPERATION_STATE_FAILED
	}
	cursorToken := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", operation.ID, operation.EventSequence)))
	return &commonv1.LongRunningOperation{
		OperationId:   string(operation.ID),
		OperationType: operation.OperationType,
		Target:        &commonv1.OperationTarget{ResourceType: operation.Target.ResourceType, ResourceId: operation.Target.ResourceID, VersionId: operation.Target.VersionID},
		State:         state,
		Progress:      &commonv1.OperationProgress{CompletedUnits: completed, TotalUnits: 1, Unit: "embedding_type", Stage: operation.Diagnostic},
		Cancellable:   false,
		LogicalIntentRevision: &commonv1.DomainRevision{
			ConsistencyDomainId: "system:embedding-catalog",
			Revision:            operation.LogicalIntentRevision,
		},
		WatchCursor: &commonv1.OperationWatchCursor{
			OperationId:   string(operation.ID),
			EventSequence: operation.EventSequence,
			Token:         cursorToken[:],
			ExpireTime:    timestamppb.New(operation.UpdateTime.Add(24 * time.Hour)),
		},
		CreateTime: timestamppb.New(operation.CreateTime),
		UpdateTime: timestamppb.New(operation.UpdateTime),
	}
}

func completedEmbeddingTypeOperation(operationType string, item catalogmodel.EmbeddingType, idempotencyKey string) *commonv1.LongRunningOperation {
	identity := operationType + ":" + string(item.ID) + ":" + strings.TrimSpace(idempotencyKey)
	operationID := uuid.NewSHA1(embeddingTypeOperationNamespace, []byte(identity)).String()
	now := item.UpdatedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return &commonv1.LongRunningOperation{OperationId: operationID, OperationType: operationType, Target: &commonv1.OperationTarget{ResourceType: "embedding_type", ResourceId: string(item.ID)}, State: commonv1.OperationState_OPERATION_STATE_SUCCEEDED, Progress: &commonv1.OperationProgress{CompletedUnits: 1, TotalUnits: 1, Unit: "embedding_type", Stage: string(item.Lifecycle)}, Cancellable: false, CreateTime: timestamppb.New(now), UpdateTime: timestamppb.New(now)}
}
