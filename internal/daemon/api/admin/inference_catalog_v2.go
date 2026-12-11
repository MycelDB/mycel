package admin

import (
	"context"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *AdminInferenceService) CreateInferenceEndpoint(ctx context.Context, req *adminv1.CreateInferenceEndpointRequest) (*adminv1.CreateInferenceEndpointResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	contract, err := inferenceEndpointContractFromProto(req.GetInitialVersion())
	if err != nil {
		return nil, err
	}
	resource, version, err := authority.CreateInferenceCatalogResource(ctx, daemoninference.CreateInferenceCatalogResourceInput{ID: req.GetInferenceEndpointId(), Kind: domaininference.CatalogResourceEndpoint, Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey(), InitialVersion: domaininference.InferenceCatalogVersion{Endpoint: &contract}})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceEndpointResponse{InferenceEndpoint: inferenceEndpointToProto(resource), InitialVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) GetInferenceEndpoint(ctx context.Context, req *adminv1.GetInferenceEndpointRequest) (*adminv1.GetInferenceEndpointResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	resource, err := authority.GetInferenceCatalogResource(ctx, scope, domaininference.CatalogResourceEndpoint, req.GetInferenceEndpointId())
	if err != nil {
		return nil, err
	}
	version, err := authority.GetInferenceCatalogVersion(ctx, scope, resource.ActiveVersionID)
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceEndpointResponse{InferenceEndpoint: inferenceEndpointToProto(resource), ActiveVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) ListInferenceEndpoints(ctx context.Context, req *adminv1.ListInferenceEndpointsRequest) (*adminv1.ListInferenceEndpointsResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceCatalogResources(ctx, scope, domaininference.CatalogResourceEndpoint)
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceEndpointsResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceEndpoints = append(response.InferenceEndpoints, inferenceEndpointToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateInferenceModel(ctx context.Context, req *adminv1.CreateInferenceModelRequest) (*adminv1.CreateInferenceModelResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	contract, err := s.inferenceModelContractFromProto(ctx, req.GetInitialVersion())
	if err != nil {
		return nil, err
	}
	resource, version, err := authority.CreateInferenceCatalogResource(ctx, daemoninference.CreateInferenceCatalogResourceInput{ID: req.GetInferenceModelId(), Kind: domaininference.CatalogResourceModel, Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey(), InitialVersion: domaininference.InferenceCatalogVersion{Model: &contract}})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceModelResponse{InferenceModel: inferenceModelToProto(resource), InitialVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) GetInferenceModel(ctx context.Context, req *adminv1.GetInferenceModelRequest) (*adminv1.GetInferenceModelResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	resource, err := authority.GetInferenceCatalogResource(ctx, scope, domaininference.CatalogResourceModel, req.GetInferenceModelId())
	if err != nil {
		return nil, err
	}
	version, err := authority.GetInferenceCatalogVersion(ctx, scope, resource.ActiveVersionID)
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceModelResponse{InferenceModel: inferenceModelToProto(resource), ActiveVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) ListInferenceModels(ctx context.Context, req *adminv1.ListInferenceModelsRequest) (*adminv1.ListInferenceModelsResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceCatalogResources(ctx, scope, domaininference.CatalogResourceModel)
	if err != nil {
		return nil, err
	}
	if kind := modelKindFromProto(req.GetKind()); kind != "" {
		filtered := items[:0]
		for _, item := range items {
			version, versionErr := authority.GetInferenceCatalogVersion(ctx, scope, item.ActiveVersionID)
			if versionErr != nil {
				return nil, versionErr
			}
			if version.Model != nil && version.Model.Kind == kind {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceModelsResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceModels = append(response.InferenceModels, inferenceModelToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateInferenceCapability(ctx context.Context, req *adminv1.CreateInferenceCapabilityRequest) (*adminv1.CreateInferenceCapabilityResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	contract, err := inferenceCapabilityContractFromProto(req.GetInitialVersion())
	if err != nil {
		return nil, err
	}
	resource, version, err := authority.CreateInferenceCatalogResource(ctx, daemoninference.CreateInferenceCatalogResourceInput{ID: req.GetInferenceCapabilityId(), Kind: domaininference.CatalogResourceCapability, Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey(), InitialVersion: domaininference.InferenceCatalogVersion{Capability: &contract}})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceCapabilityResponse{InferenceCapability: inferenceCapabilityToProto(resource), InitialVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) GetInferenceCapability(ctx context.Context, req *adminv1.GetInferenceCapabilityRequest) (*adminv1.GetInferenceCapabilityResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	resource, err := authority.GetInferenceCatalogResource(ctx, scope, domaininference.CatalogResourceCapability, req.GetInferenceCapabilityId())
	if err != nil {
		return nil, err
	}
	version, err := authority.GetInferenceCatalogVersion(ctx, scope, resource.ActiveVersionID)
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceCapabilityResponse{InferenceCapability: inferenceCapabilityToProto(resource), ActiveVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) ListInferenceCapabilities(ctx context.Context, req *adminv1.ListInferenceCapabilitiesRequest) (*adminv1.ListInferenceCapabilitiesResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceCatalogResources(ctx, scope, domaininference.CatalogResourceCapability)
	if err != nil {
		return nil, err
	}
	if operation := operationFromProto(req.GetOperation()); operation != "" {
		filtered := items[:0]
		for _, item := range items {
			version, versionErr := authority.GetInferenceCatalogVersion(ctx, scope, item.ActiveVersionID)
			if versionErr != nil {
				return nil, versionErr
			}
			if version.Capability != nil && version.Capability.Operation == operation {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceCapabilitiesResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceCapabilities = append(response.InferenceCapabilities, inferenceCapabilityToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateInferencePriceDefinition(ctx context.Context, req *adminv1.CreateInferencePriceDefinitionRequest) (*adminv1.CreateInferencePriceDefinitionResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	contract, err := inferencePriceDefinitionContractFromProto(req.GetInitialVersion())
	if err != nil {
		return nil, err
	}
	resource, version, err := authority.CreateInferenceCatalogResource(ctx, daemoninference.CreateInferenceCatalogResourceInput{ID: req.GetInferencePriceDefinitionId(), Kind: domaininference.CatalogResourcePriceDefinition, Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey(), InitialVersion: domaininference.InferenceCatalogVersion{PriceDefinition: &contract}})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferencePriceDefinitionResponse{InferencePriceDefinition: inferencePriceDefinitionToProto(resource), InitialVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) GetInferencePriceDefinition(ctx context.Context, req *adminv1.GetInferencePriceDefinitionRequest) (*adminv1.GetInferencePriceDefinitionResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	resource, err := authority.GetInferenceCatalogResource(ctx, scope, domaininference.CatalogResourcePriceDefinition, req.GetInferencePriceDefinitionId())
	if err != nil {
		return nil, err
	}
	version, err := authority.GetInferenceCatalogVersion(ctx, scope, resource.ActiveVersionID)
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferencePriceDefinitionResponse{InferencePriceDefinition: inferencePriceDefinitionToProto(resource), ActiveVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) ListInferencePriceDefinitions(ctx context.Context, req *adminv1.ListInferencePriceDefinitionsRequest) (*adminv1.ListInferencePriceDefinitionsResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceCatalogResources(ctx, scope, domaininference.CatalogResourcePriceDefinition)
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferencePriceDefinitionsResponse{NextPageToken: next}
	for _, item := range page {
		response.InferencePriceDefinitions = append(response.InferencePriceDefinitions, inferencePriceDefinitionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateInferenceCatalogVersion(ctx context.Context, req *adminv1.CreateInferenceCatalogVersionRequest) (*adminv1.CreateInferenceCatalogVersionResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	kind := catalogResourceKindFromProto(req.GetResourceKind())
	input := daemoninference.CreateInferenceCatalogVersionInput{ID: req.GetInferenceCatalogVersionId(), Kind: kind, ResourceID: req.GetResourceId(), Scope: scope, ExpectedETag: etagFromProto(req.GetResourcePrecondition()), IdempotencyKey: req.GetIdempotencyKey()}
	switch kind {
	case domaininference.CatalogResourceEndpoint:
		contract, mapErr := inferenceEndpointContractFromProto(req.GetEndpoint())
		if mapErr != nil {
			return nil, mapErr
		}
		input.Endpoint = &contract
	case domaininference.CatalogResourceModel:
		contract, mapErr := s.inferenceModelContractFromProto(ctx, req.GetModel())
		if mapErr != nil {
			return nil, mapErr
		}
		input.Model = &contract
	case domaininference.CatalogResourceCapability:
		contract, mapErr := inferenceCapabilityContractFromProto(req.GetCapability())
		if mapErr != nil {
			return nil, mapErr
		}
		input.Capability = &contract
	case domaininference.CatalogResourcePriceDefinition:
		contract, mapErr := inferencePriceDefinitionContractFromProto(req.GetPriceDefinition())
		if mapErr != nil {
			return nil, mapErr
		}
		input.PriceDefinition = &contract
	default:
		return nil, status.Error(codes.InvalidArgument, "resource_kind is required")
	}
	version, err := authority.CreateInferenceCatalogVersion(ctx, input)
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceCatalogVersionResponse{InferenceCatalogVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) GetInferenceCatalogVersion(ctx context.Context, req *adminv1.GetInferenceCatalogVersionRequest) (*adminv1.GetInferenceCatalogVersionResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	version, err := authority.GetInferenceCatalogVersion(ctx, scope, req.GetInferenceCatalogVersionId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceCatalogVersionResponse{InferenceCatalogVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) ListInferenceCatalogVersions(ctx context.Context, req *adminv1.ListInferenceCatalogVersionsRequest) (*adminv1.ListInferenceCatalogVersionsResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogRead)
	if err != nil {
		return nil, err
	}
	kind := catalogResourceKindFromProto(req.GetResourceKind())
	if kind == "" || strings.TrimSpace(req.GetResourceId()) == "" {
		return nil, status.Error(codes.InvalidArgument, "resource_kind and resource_id are required")
	}
	items, err := authority.ListInferenceCatalogVersions(ctx, scope, kind, req.GetResourceId())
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
	response := &adminv1.ListInferenceCatalogVersionsResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceCatalogVersions = append(response.InferenceCatalogVersions, inferenceCatalogVersionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) ActivateInferenceCatalogVersion(ctx context.Context, req *adminv1.ActivateInferenceCatalogVersionRequest) (*adminv1.ActivateInferenceCatalogVersionResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	version, err := authority.ActivateInferenceCatalogVersion(ctx, scope, req.GetInferenceCatalogVersionId(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ActivateInferenceCatalogVersionResponse{InferenceCatalogVersion: inferenceCatalogVersionToProto(version)}, nil
}

func (s *AdminInferenceService) RetireInferenceCatalogVersion(ctx context.Context, req *adminv1.RetireInferenceCatalogVersionRequest) (*adminv1.RetireInferenceCatalogVersionResponse, error) {
	authority, scope, err := s.inferenceCatalogAuthority(ctx, req.GetScope(), capInferenceCatalogManage)
	if err != nil {
		return nil, err
	}
	version, err := authority.RetireInferenceCatalogVersion(ctx, scope, req.GetInferenceCatalogVersionId(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	revision, err := authority.InferenceControlPlaneRevision(ctx)
	if err != nil {
		return nil, err
	}
	return &adminv1.RetireInferenceCatalogVersionResponse{Operation: completedDomainCatalogOperation("inference_catalog_version.retire", "inference_catalog_version", version.ResourceID, version.ID, req.GetIdempotencyKey(), "system:inference-control-plane", revision, version.UpdateTime)}, nil
}

func (s *AdminInferenceService) inferenceCatalogAuthority(ctx context.Context, rawScope *commonv1.ResourceScope, capability string) (InferenceCatalogAuthority, domaininference.ResourceScope, error) {
	authority, ok := s.inference.(InferenceCatalogAuthority)
	if !ok || authority == nil {
		return nil, domaininference.ResourceScope{}, status.Error(codes.FailedPrecondition, "replacement inference catalog is unavailable")
	}
	scope, access, err := inferenceResourceScopeFromProto(rawScope)
	if err != nil {
		return nil, domaininference.ResourceScope{}, err
	}
	if _, err := s.requireInferenceCapability(ctx, capability, access); err != nil {
		return nil, domaininference.ResourceScope{}, err
	}
	return authority, scope, nil
}

func inferenceResourceScopeFromProto(value *commonv1.ResourceScope) (domaininference.ResourceScope, principalservice.AccessScope, error) {
	if value == nil {
		return domaininference.ResourceScope{}, inferenceScope("", ""), nil
	}
	scope := domaininference.ResourceScope{SpaceID: strings.TrimSpace(value.GetSpaceId()), DomainID: strings.TrimSpace(value.GetDomainId())}
	if scope.DomainID != "" && scope.SpaceID == "" {
		return domaininference.ResourceScope{}, inferenceScope("", ""), status.Error(codes.InvalidArgument, "domain-scoped inference resources require space_id")
	}
	if scope.SpaceID != "" {
		if _, err := uuid.Parse(scope.SpaceID); err != nil {
			return domaininference.ResourceScope{}, inferenceScope("", ""), status.Error(codes.InvalidArgument, "scope.space_id must be a UUID")
		}
	}
	if scope.DomainID != "" {
		if _, err := uuid.Parse(scope.DomainID); err != nil {
			return domaininference.ResourceScope{}, inferenceScope("", ""), status.Error(codes.InvalidArgument, "scope.domain_id must be a UUID")
		}
	}
	return scope, inferenceScope(scope.SpaceID, scope.DomainID), nil
}

func inferenceEndpointContractFromProto(value *adminv1.InferenceEndpointVersion) (domaininference.EndpointVersionContract, error) {
	if value == nil {
		return domaininference.EndpointVersionContract{}, status.Error(codes.InvalidArgument, "endpoint version contract is required")
	}
	parameters, err := catalogParametersFromProto(value.GetResolvedParameters())
	if err != nil {
		return domaininference.EndpointVersionContract{}, err
	}
	out := domaininference.EndpointVersionContract{ConnectorType: value.GetConnectorType(), EndpointURL: value.GetEndpointUrl(), NetworkClass: networkClassFromProto(value.GetNetworkClass()), PrivacyClass: privacyClassFromProto(value.GetPrivacyClass()), ParameterDefinitions: parameterDefinitionsFromProto(value.GetParameterDefinitions()), ResolvedParameters: parameters}
	for _, authType := range value.GetCredentialAuthTypes() {
		out.CredentialAuthTypes = append(out.CredentialAuthTypes, credentialAuthTypeFromProto(authType))
	}
	return out, nil
}

func (s *AdminInferenceService) inferenceModelContractFromProto(ctx context.Context, value *adminv1.InferenceModelVersion) (domaininference.ModelVersionContract, error) {
	if value == nil {
		return domaininference.ModelVersionContract{}, status.Error(codes.InvalidArgument, "model version contract is required")
	}
	preprocessingParameters, err := catalogParametersFromProto(value.GetPreprocessingContract().GetParameters())
	if err != nil {
		return domaininference.ModelVersionContract{}, err
	}
	out := domaininference.ModelVersionContract{Kind: modelKindFromProto(value.GetKind()), ProviderModelName: value.GetProviderModelName(), InputModalities: append([]string(nil), value.GetInputModalities()...), OutputModalities: append([]string(nil), value.GetOutputModalities()...), ContextTokens: value.GetContextTokens(), MaximumOutputTokens: value.GetMaximumOutputTokens(), EmbeddingTypeID: value.GetEmbeddingTypeId(), EmbeddingTypeFingerprint: hexDigest(value.GetEmbeddingTypeFingerprint()), Preprocessing: domaininference.PreprocessingContract{ContractID: value.GetPreprocessingContract().GetContractId(), ContractVersion: value.GetPreprocessingContract().GetContractVersion(), OrderedSteps: append([]string(nil), value.GetPreprocessingContract().GetOrderedSteps()...), Parameters: preprocessingParameters, StructuralFingerprint: hexDigest(value.GetPreprocessingContract().GetStructuralFingerprint())}, Output: domaininference.OutputContract{EmbeddingTypeID: value.GetOutputContract().GetEmbeddingTypeId(), EmbeddingTypeFingerprint: hexDigest(value.GetOutputContract().GetEmbeddingTypeFingerprint()), OutputSchemaID: value.GetOutputContract().GetOutputSchemaId(), StructuralFingerprint: hexDigest(value.GetOutputContract().GetStructuralFingerprint())}}
	if out.Kind == string(domaininference.ModelKindEmbedding) {
		catalog, err := s.requireEmbeddingTypeCatalog()
		if err != nil {
			return domaininference.ModelVersionContract{}, err
		}
		typeItem, err := catalog.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(out.EmbeddingTypeID))
		if err != nil {
			return domaininference.ModelVersionContract{}, err
		}
		if typeItem.StructuralFingerprint != out.EmbeddingTypeFingerprint {
			return domaininference.ModelVersionContract{}, status.Error(codes.FailedPrecondition, "embedding model type fingerprint does not match the authoritative embedding type")
		}
	}
	return out, nil
}

func inferenceCapabilityContractFromProto(value *adminv1.InferenceCapabilityVersion) (domaininference.CapabilityVersionContract, error) {
	if value == nil {
		return domaininference.CapabilityVersionContract{}, status.Error(codes.InvalidArgument, "capability version contract is required")
	}
	parameters, err := catalogParametersFromProto(value.GetDefaultParameters())
	if err != nil {
		return domaininference.CapabilityVersionContract{}, err
	}
	return domaininference.CapabilityVersionContract{EndpointVersionID: value.GetEndpointVersionId(), ModelVersionID: value.GetModelVersionId(), Operation: operationFromProto(value.GetOperation()), SupportsJSONMode: value.GetSupportsJsonMode(), SupportsToolCalls: value.GetSupportsToolCalls(), BatchingMode: batchingModeFromProto(value.GetBatchingMode()), MaximumBatchItems: value.GetMaximumBatchItems(), MaximumInputTokens: value.GetMaximumInputTokens(), MaximumOutputTokens: value.GetMaximumOutputTokens(), ParameterDefinitions: parameterDefinitionsFromProto(value.GetParameterDefinitions()), DefaultParameters: parameters}, nil
}

func inferencePriceDefinitionContractFromProto(value *adminv1.InferencePriceDefinitionVersion) (domaininference.PriceDefinitionVersionContract, error) {
	if value == nil {
		return domaininference.PriceDefinitionVersionContract{}, status.Error(codes.InvalidArgument, "price definition version contract is required")
	}
	return domaininference.PriceDefinitionVersionContract{Currency: value.GetCurrency(), CapabilityVersionIDs: append([]string(nil), value.GetCapabilityVersionIds()...), FixedRequestMicros: value.GetFixedRequestMicros(), BatchItemMicros: value.GetBatchItemMicros(), InputMicrosPerMillionTokens: value.GetInputMicrosPerMillionTokens(), OutputMicrosPerMillionTokens: value.GetOutputMicrosPerMillionTokens()}, nil
}

func inferenceEndpointToProto(item domaininference.InferenceCatalogResource) *adminv1.InferenceEndpoint {
	return &adminv1.InferenceEndpoint{InferenceEndpointId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: item.ActiveVersionID, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func inferenceModelToProto(item domaininference.InferenceCatalogResource) *adminv1.InferenceCatalogModel {
	return &adminv1.InferenceCatalogModel{InferenceModelId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: item.ActiveVersionID, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func inferenceCapabilityToProto(item domaininference.InferenceCatalogResource) *adminv1.InferenceCapability {
	return &adminv1.InferenceCapability{InferenceCapabilityId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: item.ActiveVersionID, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func inferencePriceDefinitionToProto(item domaininference.InferenceCatalogResource) *adminv1.InferencePriceDefinition {
	return &adminv1.InferencePriceDefinition{InferencePriceDefinitionId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: item.ActiveVersionID, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func inferenceCatalogVersionToProto(item domaininference.InferenceCatalogVersion) *adminv1.InferenceCatalogVersion {
	out := &adminv1.InferenceCatalogVersion{InferenceCatalogVersionId: item.ID, ResourceKind: catalogResourceKindToProto(item.Kind), ResourceId: item.ResourceID, Version: item.Version, Scope: inferenceScopeToProto(item.Scope), StructuralFingerprint: digestBytes(item.StructuralFingerprint), Lifecycle: lifecycleToProto(item.Lifecycle), Readiness: readinessToProto(item.Readiness), Etag: digestBytes(item.ETag), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
	for _, dependency := range item.ResolvedDependencies {
		out.ResolvedDependencies = append(out.ResolvedDependencies, resolvedDependencyToProto(dependency))
	}
	for _, diagnostic := range item.Diagnostics {
		out.Diagnostics = append(out.Diagnostics, validationDiagnosticToProto(diagnostic))
	}
	if item.Endpoint != nil {
		mapped := &adminv1.InferenceEndpointVersion{ConnectorType: item.Endpoint.ConnectorType, EndpointUrl: item.Endpoint.EndpointURL, NetworkClass: networkClassToProto(item.Endpoint.NetworkClass), PrivacyClass: privacyClassToProto(item.Endpoint.PrivacyClass), ParameterDefinitions: parameterDefinitionsToProto(item.Endpoint.ParameterDefinitions), ResolvedParameters: catalogParametersToProto(item.Endpoint.ResolvedParameters)}
		for _, authType := range item.Endpoint.CredentialAuthTypes {
			mapped.CredentialAuthTypes = append(mapped.CredentialAuthTypes, credentialAuthTypeToProto(authType))
		}
		out.Contract = &adminv1.InferenceCatalogVersion_Endpoint{Endpoint: mapped}
	} else if item.Model != nil {
		mapped := &adminv1.InferenceModelVersion{Kind: modelKindToProto(item.Model.Kind), ProviderModelName: item.Model.ProviderModelName, InputModalities: append([]string(nil), item.Model.InputModalities...), OutputModalities: append([]string(nil), item.Model.OutputModalities...), ContextTokens: item.Model.ContextTokens, MaximumOutputTokens: item.Model.MaximumOutputTokens, EmbeddingTypeId: item.Model.EmbeddingTypeID, EmbeddingTypeFingerprint: digestBytes(item.Model.EmbeddingTypeFingerprint), PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: item.Model.Preprocessing.ContractID, ContractVersion: item.Model.Preprocessing.ContractVersion, OrderedSteps: append([]string(nil), item.Model.Preprocessing.OrderedSteps...), Parameters: catalogParametersToProto(item.Model.Preprocessing.Parameters), StructuralFingerprint: digestBytes(item.Model.Preprocessing.StructuralFingerprint)}, OutputContract: &commonv1.InferenceOutputContract{EmbeddingTypeId: item.Model.Output.EmbeddingTypeID, EmbeddingTypeFingerprint: digestBytes(item.Model.Output.EmbeddingTypeFingerprint), OutputSchemaId: item.Model.Output.OutputSchemaID, StructuralFingerprint: digestBytes(item.Model.Output.StructuralFingerprint)}}
		out.Contract = &adminv1.InferenceCatalogVersion_Model{Model: mapped}
	} else if item.Capability != nil {
		mapped := &adminv1.InferenceCapabilityVersion{EndpointVersionId: item.Capability.EndpointVersionID, ModelVersionId: item.Capability.ModelVersionID, Operation: operationToProto(item.Capability.Operation), SupportsJsonMode: item.Capability.SupportsJSONMode, SupportsToolCalls: item.Capability.SupportsToolCalls, BatchingMode: batchingModeToProto(item.Capability.BatchingMode), MaximumBatchItems: item.Capability.MaximumBatchItems, MaximumInputTokens: item.Capability.MaximumInputTokens, MaximumOutputTokens: item.Capability.MaximumOutputTokens, ParameterDefinitions: parameterDefinitionsToProto(item.Capability.ParameterDefinitions), DefaultParameters: catalogParametersToProto(item.Capability.DefaultParameters)}
		out.Contract = &adminv1.InferenceCatalogVersion_Capability{Capability: mapped}
	} else if item.PriceDefinition != nil {
		mapped := &adminv1.InferencePriceDefinitionVersion{Currency: item.PriceDefinition.Currency, CapabilityVersionIds: append([]string(nil), item.PriceDefinition.CapabilityVersionIDs...), FixedRequestMicros: item.PriceDefinition.FixedRequestMicros, BatchItemMicros: item.PriceDefinition.BatchItemMicros, InputMicrosPerMillionTokens: item.PriceDefinition.InputMicrosPerMillionTokens, OutputMicrosPerMillionTokens: item.PriceDefinition.OutputMicrosPerMillionTokens}
		out.Contract = &adminv1.InferenceCatalogVersion_PriceDefinition{PriceDefinition: mapped}
	}
	return out
}

func inferenceScopeToProto(scope domaininference.ResourceScope) *commonv1.ResourceScope {
	return &commonv1.ResourceScope{SpaceId: scope.SpaceID, DomainId: scope.DomainID}
}

func catalogResourceKindFromProto(value adminv1.InferenceCatalogResourceKind) domaininference.CatalogResourceKind {
	switch value {
	case adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_ENDPOINT:
		return domaininference.CatalogResourceEndpoint
	case adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_MODEL:
		return domaininference.CatalogResourceModel
	case adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_CAPABILITY:
		return domaininference.CatalogResourceCapability
	case adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_PRICE_DEFINITION:
		return domaininference.CatalogResourcePriceDefinition
	default:
		return ""
	}
}

func catalogResourceKindToProto(value domaininference.CatalogResourceKind) adminv1.InferenceCatalogResourceKind {
	switch value {
	case domaininference.CatalogResourceEndpoint:
		return adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_ENDPOINT
	case domaininference.CatalogResourceModel:
		return adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_MODEL
	case domaininference.CatalogResourceCapability:
		return adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_CAPABILITY
	case domaininference.CatalogResourcePriceDefinition:
		return adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_PRICE_DEFINITION
	default:
		return adminv1.InferenceCatalogResourceKind_INFERENCE_CATALOG_RESOURCE_KIND_UNSPECIFIED
	}
}

func modelKindFromProto(value commonv1.InferenceModelKind) string {
	switch value {
	case commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE:
		return string(domaininference.ModelKindGenerative)
	case commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_EMBEDDING:
		return string(domaininference.ModelKindEmbedding)
	case commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_RERANKER:
		return string(domaininference.ModelKindReranker)
	default:
		return ""
	}
}

func modelKindToProto(value string) commonv1.InferenceModelKind {
	switch value {
	case string(domaininference.ModelKindGenerative):
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE
	case string(domaininference.ModelKindEmbedding):
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_EMBEDDING
	case string(domaininference.ModelKindReranker):
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_RERANKER
	default:
		return commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_UNSPECIFIED
	}
}

func operationFromProto(value commonv1.InferenceOperation) string {
	switch value {
	case commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS:
		return string(domaininference.OperationEmbeddings)
	case commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT:
		return string(domaininference.OperationChat)
	case commonv1.InferenceOperation_INFERENCE_OPERATION_RERANK:
		return string(domaininference.OperationRerank)
	case commonv1.InferenceOperation_INFERENCE_OPERATION_SUMMARIZE:
		return string(domaininference.OperationSummarize)
	case commonv1.InferenceOperation_INFERENCE_OPERATION_CLASSIFY:
		return string(domaininference.OperationClassify)
	case commonv1.InferenceOperation_INFERENCE_OPERATION_IMAGE_ANALYSIS:
		return string(domaininference.OperationImageAnalysis)
	default:
		return ""
	}
}

func operationToProto(value string) commonv1.InferenceOperation {
	switch value {
	case string(domaininference.OperationEmbeddings):
		return commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS
	case string(domaininference.OperationChat):
		return commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT
	case string(domaininference.OperationRerank):
		return commonv1.InferenceOperation_INFERENCE_OPERATION_RERANK
	case string(domaininference.OperationSummarize):
		return commonv1.InferenceOperation_INFERENCE_OPERATION_SUMMARIZE
	case string(domaininference.OperationClassify):
		return commonv1.InferenceOperation_INFERENCE_OPERATION_CLASSIFY
	case string(domaininference.OperationImageAnalysis):
		return commonv1.InferenceOperation_INFERENCE_OPERATION_IMAGE_ANALYSIS
	default:
		return commonv1.InferenceOperation_INFERENCE_OPERATION_UNSPECIFIED
	}
}

func networkClassFromProto(value commonv1.InferenceNetworkClass) string {
	if value == commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_UNSPECIFIED {
		return ""
	}
	return strings.TrimPrefix(value.String(), "INFERENCE_NETWORK_CLASS_")
}
func privacyClassFromProto(value commonv1.InferencePrivacyClass) string {
	if value == commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_UNSPECIFIED {
		return ""
	}
	return strings.TrimPrefix(value.String(), "INFERENCE_PRIVACY_CLASS_")
}
func credentialAuthTypeFromProto(value commonv1.InferenceCredentialAuthType) string {
	if value == commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_UNSPECIFIED {
		return ""
	}
	return strings.TrimPrefix(value.String(), "INFERENCE_CREDENTIAL_AUTH_TYPE_")
}
func batchingModeFromProto(value commonv1.InferenceBatchingMode) string {
	if value == commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_UNSPECIFIED {
		return ""
	}
	return strings.TrimPrefix(value.String(), "INFERENCE_BATCHING_MODE_")
}

func networkClassToProto(value string) commonv1.InferenceNetworkClass {
	return commonv1.InferenceNetworkClass(commonv1.InferenceNetworkClass_value["INFERENCE_NETWORK_CLASS_"+value])
}
func privacyClassToProto(value string) commonv1.InferencePrivacyClass {
	return commonv1.InferencePrivacyClass(commonv1.InferencePrivacyClass_value["INFERENCE_PRIVACY_CLASS_"+value])
}
func credentialAuthTypeToProto(value string) commonv1.InferenceCredentialAuthType {
	return commonv1.InferenceCredentialAuthType(commonv1.InferenceCredentialAuthType_value["INFERENCE_CREDENTIAL_AUTH_TYPE_"+value])
}
func batchingModeToProto(value string) commonv1.InferenceBatchingMode {
	return commonv1.InferenceBatchingMode(commonv1.InferenceBatchingMode_value["INFERENCE_BATCHING_MODE_"+value])
}

func parameterDefinitionsFromProto(values []*commonv1.TypedParameterDefinition) []domaininference.ParameterDefinition {
	out := make([]domaininference.ParameterDefinition, 0, len(values))
	for _, value := range values {
		if value == nil {
			continue
		}
		item := domaininference.ParameterDefinition{Name: value.GetName(), DisplayName: value.GetDisplayName(), Description: value.GetDescription(), ValueType: strings.TrimPrefix(value.GetValueType().String(), "PARAMETER_VALUE_TYPE_"), Required: value.GetRequired(), Sensitive: value.GetSensitive(), MinimumNumber: value.GetMinimumNumber(), MaximumNumber: value.GetMaximumNumber(), MaximumLength: value.GetMaximumLength()}
		if value.DefaultValue != nil {
			if mapped, err := parameterValueFromProto(value.DefaultValue); err == nil {
				item.DefaultValue = &mapped
			}
		}
		for _, allowed := range value.GetAllowedValues() {
			if mapped, err := parameterValueFromProto(allowed); err == nil {
				item.AllowedValues = append(item.AllowedValues, mapped)
			}
		}
		out = append(out, item)
	}
	return out
}

func parameterDefinitionsToProto(values []domaininference.ParameterDefinition) []*commonv1.TypedParameterDefinition {
	out := make([]*commonv1.TypedParameterDefinition, 0, len(values))
	for _, value := range values {
		item := &commonv1.TypedParameterDefinition{Name: value.Name, DisplayName: value.DisplayName, Description: value.Description, ValueType: commonv1.ParameterValueType(commonv1.ParameterValueType_value["PARAMETER_VALUE_TYPE_"+value.ValueType]), Required: value.Required, Sensitive: value.Sensitive, MinimumNumber: value.MinimumNumber, MaximumNumber: value.MaximumNumber, MaximumLength: value.MaximumLength}
		if value.DefaultValue != nil {
			item.DefaultValue = parameterValueToProto(*value.DefaultValue)
		}
		for _, allowed := range value.AllowedValues {
			item.AllowedValues = append(item.AllowedValues, parameterValueToProto(allowed))
		}
		out = append(out, item)
	}
	return out
}

func hexDigest(value []byte) string {
	if len(value) == 0 {
		return ""
	}
	const digits = "0123456789abcdef"
	out := make([]byte, len(value)*2)
	for i, b := range value {
		out[i*2], out[i*2+1] = digits[b>>4], digits[b&0x0f]
	}
	return string(out)
}
