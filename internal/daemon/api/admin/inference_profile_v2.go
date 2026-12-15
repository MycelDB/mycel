package admin

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *AdminInferenceService) CreateInferenceProfile(ctx context.Context, req *adminv1.CreateInferenceProfileRequest) (*adminv1.CreateInferenceProfileResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.CreateInferenceProfile(ctx, daemoninference.CreateInferenceProfileInput{ID: req.GetInferenceProfileId(), Scope: scope, Key: req.GetKey(), DisplayName: req.GetDisplayName(), Description: req.GetDescription(), Labels: req.GetLabels(), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceProfileResponse{InferenceProfile: inferenceProfileToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceProfile(ctx context.Context, req *adminv1.GetInferenceProfileRequest) (*adminv1.GetInferenceProfileResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceProfile(ctx, scope, req.GetInferenceProfileId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceProfileResponse{InferenceProfile: inferenceProfileToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceProfiles(ctx context.Context, req *adminv1.ListInferenceProfilesRequest) (*adminv1.ListInferenceProfilesResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceProfiles(ctx, scope, req.GetIncludeDeleted())
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceProfilesResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceProfiles = append(response.InferenceProfiles, inferenceProfileToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) CreateInferenceProfileVersion(ctx context.Context, req *adminv1.CreateInferenceProfileVersionRequest) (*adminv1.CreateInferenceProfileVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileManage)
	if err != nil {
		return nil, err
	}
	parameters, err := catalogParametersFromProto(req.GetDefaultParameters())
	if err != nil {
		return nil, err
	}
	input := daemoninference.CreateInferenceProfileVersionInput{ID: req.GetInferenceProfileVersionId(), ProfileID: req.GetInferenceProfileId(), Scope: scope, Operation: operationFromProto(req.GetOperation()), UsageModes: workloadModesFromProto(req.GetUsageModes()), EmbeddingTypeID: req.GetEmbeddingTypeId(), ModelVersionID: req.GetModelVersionId(), Preprocessing: preprocessingFromProto(req.GetPreprocessingContract()), Output: outputFromProto(req.GetOutputContract()), PrivacyRequirement: managedPrivacyRequirementFromProto(req.GetPrivacyRequirement()), RoutePolicy: routePolicyFromProto(req.GetRoutePolicy()), BudgetPolicyVersionID: req.GetBudgetPolicyVersionId(), DefaultParameters: parameters, ExpectedETag: etagFromProto(req.GetProfilePrecondition()), IdempotencyKey: req.GetIdempotencyKey()}
	var claimID catalogmodel.UsageClaimID
	if input.Operation == string(domaininference.OperationEmbeddings) {
		typeCatalog, catalogErr := s.requireEmbeddingTypeCatalog()
		if catalogErr != nil {
			return nil, catalogErr
		}
		typeItem, catalogErr := typeCatalog.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(input.EmbeddingTypeID))
		if catalogErr != nil {
			return nil, catalogErr
		}
		input.EmbeddingTypeFingerprint = typeItem.StructuralFingerprint
		versionID := input.ID
		if strings.TrimSpace(versionID) == "" {
			versionID = uuid.NewString()
			input.ID = versionID
		}
		operationIdentity := strings.Join([]string{"inference-profile-version", scope.SpaceID, scope.DomainID, versionID}, ":")
		claim, reserveErr := typeCatalog.ReserveUsageClaim(ctx, catalogservice.ReserveUsageClaimInput{EmbeddingTypeID: typeItem.ID, OwnerPartitionID: "system:inference-control-plane", Root: catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: input.ProfileID, VersionID: versionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID}, RootClass: catalogmodel.ClaimRootInferenceProfileVersion, OperationIdentity: operationIdentity})
		if reserveErr != nil {
			return nil, reserveErr
		}
		claimID = claim.ID
		input.EmbeddingTypeUsageClaimID = string(claim.ID)
	}
	item, err := authority.CreateInferenceProfileVersion(ctx, input)
	if err != nil {
		if claimID != "" && definitiveCatalogRejection(err) {
			tombstone := catalogmodel.LocalClaimTombstone{UsageClaimID: string(claimID), EmbeddingTypeID: input.EmbeddingTypeID, EmbeddingTypeFingerprint: input.EmbeddingTypeFingerprint, Root: catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: input.ProfileID, VersionID: input.ID, SpaceID: scope.SpaceID, DomainID: scope.DomainID}, Diagnostic: err.Error()}
			if tombstoneErr := authority.RecordAbandonedInferenceProfileClaim(ctx, scope, tombstone, "abandon:"+string(claimID)); tombstoneErr == nil {
				_, _ = s.embeddingTypeCatalog.ReleaseUsageClaim(ctx, claimID, "release-abandoned:"+string(claimID))
			}
		}
		return nil, err
	}
	if claimID != "" {
		if _, err := s.embeddingTypeCatalog.BindUsageClaim(ctx, claimID, "bind:"+string(claimID)); err != nil {
			return nil, err
		}
	}
	return &adminv1.CreateInferenceProfileVersionResponse{InferenceProfileVersion: inferenceProfileVersionToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceProfileVersion(ctx context.Context, req *adminv1.GetInferenceProfileVersionRequest) (*adminv1.GetInferenceProfileVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceProfileVersion(ctx, scope, req.GetInferenceProfileVersionId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceProfileVersionResponse{InferenceProfileVersion: inferenceProfileVersionToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceProfileVersions(ctx context.Context, req *adminv1.ListInferenceProfileVersionsRequest) (*adminv1.ListInferenceProfileVersionsResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceProfileVersions(ctx, scope, req.GetInferenceProfileId())
	if err != nil {
		return nil, err
	}
	allowed := map[catalogmodel.Lifecycle]bool{}
	for _, value := range req.GetLifecycle() {
		if mapped := embeddingLifecycleFromProto(value); mapped != "" {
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
	response := &adminv1.ListInferenceProfileVersionsResponse{NextPageToken: next}
	for _, item := range page {
		response.InferenceProfileVersions = append(response.InferenceProfileVersions, inferenceProfileVersionToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) ActivateInferenceProfileVersion(ctx context.Context, req *adminv1.ActivateInferenceProfileVersionRequest) (*adminv1.ActivateInferenceProfileVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileManage)
	if err != nil {
		return nil, err
	}
	profile, version, err := authority.ActivateInferenceProfileVersion(ctx, scope, req.GetInferenceProfileVersionId(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ActivateInferenceProfileVersionResponse{InferenceProfile: inferenceProfileToProto(profile), InferenceProfileVersion: inferenceProfileVersionToProto(version)}, nil
}

func (s *AdminInferenceService) DeprecateInferenceProfileVersion(ctx context.Context, req *adminv1.DeprecateInferenceProfileVersionRequest) (*adminv1.DeprecateInferenceProfileVersionResponse, error) {
	item, err := s.setProfileLifecycle(ctx, req.GetScope(), req.GetInferenceProfileVersionId(), catalogmodel.LifecycleDeprecated, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.DeprecateInferenceProfileVersionResponse{InferenceProfileVersion: inferenceProfileVersionToProto(item)}, nil
}
func (s *AdminInferenceService) ReactivateInferenceProfileVersion(ctx context.Context, req *adminv1.ReactivateInferenceProfileVersionRequest) (*adminv1.ReactivateInferenceProfileVersionResponse, error) {
	item, err := s.setProfileLifecycle(ctx, req.GetScope(), req.GetInferenceProfileVersionId(), catalogmodel.LifecycleActive, req.GetPrecondition(), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ReactivateInferenceProfileVersionResponse{InferenceProfileVersion: inferenceProfileVersionToProto(item)}, nil
}

func (s *AdminInferenceService) RetireInferenceProfileVersion(ctx context.Context, req *adminv1.RetireInferenceProfileVersionRequest) (*adminv1.RetireInferenceProfileVersionResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.SetInferenceProfileVersionLifecycle(ctx, scope, req.GetInferenceProfileVersionId(), catalogmodel.LifecycleRetired, etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	revision, err := authority.InferenceControlPlaneRevision(ctx)
	if err != nil {
		return nil, err
	}
	return &adminv1.RetireInferenceProfileVersionResponse{Operation: completedDomainCatalogOperation("inference_profile_version.retire", "inference_profile", item.ProfileID, item.ID, req.GetIdempotencyKey(), "system:inference-control-plane", revision, item.UpdateTime)}, nil
}

func (s *AdminInferenceService) DeleteInferenceProfile(ctx context.Context, req *adminv1.DeleteInferenceProfileRequest) (*adminv1.DeleteInferenceProfileResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileManage)
	if err != nil {
		return nil, err
	}
	item, tombstones, err := authority.DeleteInferenceProfile(ctx, scope, req.GetInferenceProfileId(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	if len(tombstones) > 0 {
		catalog, err := s.requireEmbeddingTypeCatalog()
		if err != nil {
			return nil, err
		}
		for _, tombstone := range tombstones {
			if _, err := catalog.ReleaseUsageClaim(ctx, catalogmodel.UsageClaimID(tombstone.UsageClaimID), "release-deleted:"+tombstone.UsageClaimID); err != nil {
				return nil, err
			}
		}
	}
	revision, err := authority.InferenceControlPlaneRevision(ctx)
	if err != nil {
		return nil, err
	}
	return &adminv1.DeleteInferenceProfileResponse{Operation: completedDomainCatalogOperation("inference_profile.delete", "inference_profile", item.ID, "", req.GetIdempotencyKey(), "system:inference-control-plane", revision, item.UpdateTime)}, nil
}

func (s *AdminInferenceService) ListInferenceProfileUsage(ctx context.Context, req *adminv1.ListInferenceProfileUsageRequest) (*adminv1.ListInferenceProfileUsageResponse, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, req.GetScope(), capInferenceProfileRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceProfileUsage(ctx, scope, req.GetInferenceProfileId(), req.GetInferenceProfileVersionId())
	if err != nil {
		return nil, err
	}
	page, next, err := paginateAdminInference(items, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceProfileUsageResponse{NextPageToken: next}
	for _, item := range page {
		response.Usage = append(response.Usage, usageReferenceToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) setProfileLifecycle(ctx context.Context, rawScope *commonv1.ResourceScope, versionID string, target catalogmodel.Lifecycle, precondition *commonv1.EtagPrecondition, idempotencyKey string) (domaininference.InferenceProfileVersion, error) {
	authority, scope, err := s.managedInferenceAuthority(ctx, rawScope, capInferenceProfileManage)
	if err != nil {
		return domaininference.InferenceProfileVersion{}, err
	}
	return authority.SetInferenceProfileVersionLifecycle(ctx, scope, versionID, target, etagFromProto(precondition), idempotencyKey)
}

func (s *AdminInferenceService) managedInferenceAuthority(ctx context.Context, rawScope *commonv1.ResourceScope, capability string) (ManagedInferenceAuthority, domaininference.ResourceScope, error) {
	authority, ok := s.inference.(ManagedInferenceAuthority)
	if !ok || authority == nil {
		return nil, domaininference.ResourceScope{}, status.Error(codes.FailedPrecondition, "replacement managed inference authority is unavailable")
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

func inferenceProfileToProto(item domaininference.InferenceProfile) *adminv1.InferenceProfile {
	return &adminv1.InferenceProfile{InferenceProfileId: item.ID, Scope: inferenceScopeToProto(item.Scope), Key: item.Key, DisplayName: item.DisplayName, Description: item.Description, ActiveVersionId: item.ActiveVersionID, Etag: digestBytes(item.ETag), Labels: copyCatalogStringMap(item.Labels), CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime), DeleteTime: timestampOrNil(item.DeleteTime)}
}

func inferenceProfileVersionToProto(item domaininference.InferenceProfileVersion) *adminv1.InferenceProfileVersion {
	out := &adminv1.InferenceProfileVersion{InferenceProfileVersionId: item.ID, InferenceProfileId: item.ProfileID, Version: item.Version, Scope: inferenceScopeToProto(item.Scope), Operation: operationToProto(item.Operation), UsageModes: workloadModesToProto(item.UsageModes), EmbeddingTypeId: item.EmbeddingTypeID, EmbeddingTypeFingerprint: digestBytes(item.EmbeddingTypeFingerprint), EmbeddingTypeUsageClaimId: item.EmbeddingTypeUsageClaimID, ModelVersionId: item.ModelVersionID, PreprocessingContract: preprocessingToProto(item.Preprocessing), OutputContract: outputToProto(item.Output), PrivacyRequirement: managedPrivacyRequirementToProto(item.PrivacyRequirement), RoutePolicy: routePolicyToProto(item.RoutePolicy), BudgetPolicyVersionId: item.BudgetPolicyVersionID, ParameterDefinitions: parameterDefinitionsToProto(item.ParameterDefinitions), DefaultParameters: catalogParametersToProto(item.DefaultParameters), StructuralFingerprint: digestBytes(item.StructuralFingerprint), Lifecycle: lifecycleToProto(item.Lifecycle), Readiness: readinessToProto(item.Readiness), Etag: digestBytes(item.ETag), CreateRevision: &commonv1.DomainRevision{ConsistencyDomainId: "system:inference-control-plane", Revision: item.CreateRevision}, CreateTime: timestamppb.New(item.CreateTime), UpdateTime: timestamppb.New(item.UpdateTime)}
	for _, value := range item.ResolvedDependencies {
		out.ResolvedDependencies = append(out.ResolvedDependencies, resolvedDependencyToProto(value))
	}
	for _, value := range item.Diagnostics {
		out.Diagnostics = append(out.Diagnostics, validationDiagnosticToProto(value))
	}
	return out
}

func workloadModesFromProto(values []commonv1.InferenceWorkloadMode) []domaininference.WorkloadMode {
	out := make([]domaininference.WorkloadMode, 0, len(values))
	for _, value := range values {
		if value != commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_UNSPECIFIED {
			out = append(out, domaininference.WorkloadMode(strings.TrimPrefix(value.String(), "INFERENCE_WORKLOAD_MODE_")))
		}
	}
	return out
}
func workloadModesToProto(values []domaininference.WorkloadMode) []commonv1.InferenceWorkloadMode {
	out := make([]commonv1.InferenceWorkloadMode, 0, len(values))
	for _, value := range values {
		out = append(out, commonv1.InferenceWorkloadMode(commonv1.InferenceWorkloadMode_value["INFERENCE_WORKLOAD_MODE_"+string(value)]))
	}
	return out
}
func preprocessingFromProto(value *commonv1.InferencePreprocessingContract) domaininference.PreprocessingContract {
	if value == nil {
		return domaininference.PreprocessingContract{}
	}
	parameters, _ := catalogParametersFromProto(value.GetParameters())
	return domaininference.PreprocessingContract{ContractID: value.GetContractId(), ContractVersion: value.GetContractVersion(), OrderedSteps: append([]string(nil), value.GetOrderedSteps()...), Parameters: parameters, StructuralFingerprint: hexDigest(value.GetStructuralFingerprint())}
}
func preprocessingToProto(value domaininference.PreprocessingContract) *commonv1.InferencePreprocessingContract {
	return &commonv1.InferencePreprocessingContract{ContractId: value.ContractID, ContractVersion: value.ContractVersion, OrderedSteps: append([]string(nil), value.OrderedSteps...), Parameters: catalogParametersToProto(value.Parameters), StructuralFingerprint: digestBytes(value.StructuralFingerprint)}
}
func outputFromProto(value *commonv1.InferenceOutputContract) domaininference.OutputContract {
	if value == nil {
		return domaininference.OutputContract{}
	}
	return domaininference.OutputContract{EmbeddingTypeID: value.GetEmbeddingTypeId(), EmbeddingTypeFingerprint: hexDigest(value.GetEmbeddingTypeFingerprint()), OutputSchemaID: value.GetOutputSchemaId(), StructuralFingerprint: hexDigest(value.GetStructuralFingerprint())}
}
func outputToProto(value domaininference.OutputContract) *commonv1.InferenceOutputContract {
	return &commonv1.InferenceOutputContract{EmbeddingTypeId: value.EmbeddingTypeID, EmbeddingTypeFingerprint: digestBytes(value.EmbeddingTypeFingerprint), OutputSchemaId: value.OutputSchemaID, StructuralFingerprint: digestBytes(value.StructuralFingerprint)}
}
func managedPrivacyRequirementFromProto(value *commonv1.InferencePrivacyRequirement) domaininference.PrivacyRequirementContract {
	if value == nil {
		return domaininference.PrivacyRequirementContract{}
	}
	out := domaininference.PrivacyRequirementContract{RequireLocalEndpoint: value.GetRequireLocalEndpoint(), DisallowThirdParty: value.GetDisallowThirdParty()}
	for _, item := range value.GetAllowedPrivacyClasses() {
		out.AllowedPrivacyClasses = append(out.AllowedPrivacyClasses, privacyClassFromProto(item))
	}
	return out
}
func managedPrivacyRequirementToProto(value domaininference.PrivacyRequirementContract) *commonv1.InferencePrivacyRequirement {
	out := &commonv1.InferencePrivacyRequirement{RequireLocalEndpoint: value.RequireLocalEndpoint, DisallowThirdParty: value.DisallowThirdParty}
	for _, item := range value.AllowedPrivacyClasses {
		out.AllowedPrivacyClasses = append(out.AllowedPrivacyClasses, privacyClassToProto(item))
	}
	return out
}
func routePolicyFromProto(value *commonv1.InferenceRoutePolicy) domaininference.RoutePolicyContract {
	if value == nil {
		return domaininference.RoutePolicyContract{}
	}
	out := domaininference.RoutePolicyContract{RetryAmbiguousOutcomes: value.GetRetryAmbiguousOutcomes(), MaximumAttempts: value.GetMaximumAttempts(), StructuralFingerprint: hexDigest(value.GetStructuralFingerprint())}
	for _, item := range value.GetOrderedTargets() {
		out.OrderedTargets = append(out.OrderedTargets, domaininference.RouteTarget{EndpointVersionID: item.GetEndpointVersionId(), ModelVersionID: item.GetModelVersionId(), CapabilityVersionID: item.GetCapabilityVersionId(), CredentialID: item.GetCredentialId(), Priority: item.GetPriority(), FailoverEligible: item.GetFailoverEligible()})
	}
	return out
}
func routePolicyToProto(value domaininference.RoutePolicyContract) *commonv1.InferenceRoutePolicy {
	out := &commonv1.InferenceRoutePolicy{RetryAmbiguousOutcomes: value.RetryAmbiguousOutcomes, MaximumAttempts: value.MaximumAttempts, StructuralFingerprint: digestBytes(value.StructuralFingerprint)}
	for _, item := range value.OrderedTargets {
		out.OrderedTargets = append(out.OrderedTargets, &commonv1.InferenceRouteTarget{EndpointVersionId: item.EndpointVersionID, ModelVersionId: item.ModelVersionID, CapabilityVersionId: item.CapabilityVersionID, CredentialId: item.CredentialID, Priority: item.Priority, FailoverEligible: item.FailoverEligible})
	}
	return out
}

var _ = time.Time{}
