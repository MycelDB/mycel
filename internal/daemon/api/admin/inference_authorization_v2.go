package admin

import (
	"context"
	"strings"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *AdminInferenceService) CreateInferenceCredentialGrant(ctx context.Context, req *adminv1.CreateInferenceCredentialGrantRequest) (*adminv1.CreateInferenceCredentialGrantResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationManage)
	if err != nil {
		return nil, err
	}
	workloadScope, err := inferenceWorkloadScopeFromProto(req.GetWorkloadScope())
	if err != nil {
		return nil, err
	}
	item, err := authority.CreateInferenceCredentialGrant(ctx, daemoninference.CreateInferenceCredentialGrantInput{ID: req.GetInferenceCredentialGrantId(), ResourceScope: scope, CredentialID: req.GetInferenceCredentialId(), WorkloadScope: workloadScope, Operations: operationsFromProto(req.GetOperations()), UsageModes: workloadModesFromProto(req.GetUsageModes()), ProfileVersionIDs: req.GetInferenceProfileVersionIds(), CapabilityVersionIDs: req.GetCapabilityVersionIds(), ActorPrincipalIDs: req.GetActorPrincipalIds(), OnBehalfOfPrincipalIDs: req.GetOnBehalfOfPrincipalIds(), Priority: req.GetPriority(), ExpireTime: inferenceAuthorizationTimeFromProto(req.GetExpireTime()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceCredentialGrantResponse{Grant: inferenceCredentialGrantToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceCredentialGrant(ctx context.Context, req *adminv1.GetInferenceCredentialGrantRequest) (*adminv1.GetInferenceCredentialGrantResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceCredentialGrant(ctx, scope, req.GetInferenceCredentialGrantId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceCredentialGrantResponse{Grant: inferenceCredentialGrantToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceCredentialGrants(ctx context.Context, req *adminv1.ListInferenceCredentialGrantsRequest) (*adminv1.ListInferenceCredentialGrantsResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceCredentialGrants(ctx, scope)
	if err != nil {
		return nil, err
	}
	states := map[domaininference.InferenceAuthorizationState]bool{}
	for _, value := range req.GetState() {
		if stateValue := inferenceAuthorizationStateFromProto(value); stateValue != "" {
			states[stateValue] = true
		}
	}
	filtered := items[:0]
	for _, item := range items {
		if req.GetInferenceCredentialId() != "" && item.CredentialID != req.GetInferenceCredentialId() {
			continue
		}
		if len(states) > 0 && !states[item.State] {
			continue
		}
		filtered = append(filtered, item)
	}
	page, next, err := paginateAdminInference(filtered, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceCredentialGrantsResponse{NextPageToken: next}
	for _, item := range page {
		response.Grants = append(response.Grants, inferenceCredentialGrantToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) RevokeInferenceCredentialGrant(ctx context.Context, req *adminv1.RevokeInferenceCredentialGrantRequest) (*adminv1.RevokeInferenceCredentialGrantResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.RevokeInferenceCredentialGrant(ctx, scope, req.GetInferenceCredentialGrantId(), req.GetReason(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.RevokeInferenceCredentialGrantResponse{Grant: inferenceCredentialGrantToProto(item)}, nil
}

func (s *AdminInferenceService) CreateInferenceAuthorizationPolicy(ctx context.Context, req *adminv1.CreateInferenceAuthorizationPolicyRequest) (*adminv1.CreateInferenceAuthorizationPolicyResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationManage)
	if err != nil {
		return nil, err
	}
	workloadScope, err := inferenceWorkloadScopeFromProto(req.GetWorkloadScope())
	if err != nil {
		return nil, err
	}
	item, err := authority.CreateInferenceAuthorizationPolicy(ctx, daemoninference.CreateInferenceAuthorizationPolicyInput{ID: req.GetInferenceAuthorizationPolicyId(), ResourceScope: scope, WorkloadScope: workloadScope, Operations: operationsFromProto(req.GetOperations()), UsageModes: workloadModesFromProto(req.GetUsageModes()), ProfileVersionIDs: req.GetInferenceProfileVersionIds(), EndpointVersionIDs: req.GetEndpointVersionIds(), ModelVersionIDs: req.GetModelVersionIds(), CapabilityVersionIDs: req.GetCapabilityVersionIds(), Action: inferencePolicyActionFromProto(req.GetAction()), NoInference: req.GetNoInference(), PrivacyRequirement: managedPrivacyRequirementFromProto(req.GetPrivacyRequirement()), MaximumInputTokens: req.GetMaximumInputTokens(), MaximumOutputTokens: req.GetMaximumOutputTokens(), MaximumRequestsPerRun: req.GetMaximumRequestsPerRun(), DataClasses: req.GetDataClasses(), Priority: req.GetPriority(), ExpireTime: inferenceAuthorizationTimeFromProto(req.GetExpireTime()), IdempotencyKey: req.GetIdempotencyKey()})
	if err != nil {
		return nil, err
	}
	return &adminv1.CreateInferenceAuthorizationPolicyResponse{Policy: inferenceAuthorizationPolicyToProto(item)}, nil
}

func (s *AdminInferenceService) GetInferenceAuthorizationPolicy(ctx context.Context, req *adminv1.GetInferenceAuthorizationPolicyRequest) (*adminv1.GetInferenceAuthorizationPolicyResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationRead)
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceAuthorizationPolicy(ctx, scope, req.GetInferenceAuthorizationPolicyId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceAuthorizationPolicyResponse{Policy: inferenceAuthorizationPolicyToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceAuthorizationPolicies(ctx context.Context, req *adminv1.ListInferenceAuthorizationPoliciesRequest) (*adminv1.ListInferenceAuthorizationPoliciesResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationRead)
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceAuthorizationPolicies(ctx, scope)
	if err != nil {
		return nil, err
	}
	states := map[domaininference.InferenceAuthorizationState]bool{}
	for _, value := range req.GetState() {
		if stateValue := inferenceAuthorizationStateFromProto(value); stateValue != "" {
			states[stateValue] = true
		}
	}
	filtered := items[:0]
	for _, item := range items {
		if len(states) == 0 || states[item.State] {
			filtered = append(filtered, item)
		}
	}
	page, next, err := paginateAdminInference(filtered, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceAuthorizationPoliciesResponse{NextPageToken: next}
	for _, item := range page {
		response.Policies = append(response.Policies, inferenceAuthorizationPolicyToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) ExpireInferenceAuthorizationPolicy(ctx context.Context, req *adminv1.ExpireInferenceAuthorizationPolicyRequest) (*adminv1.ExpireInferenceAuthorizationPolicyResponse, error) {
	authority, scope, err := s.inferenceAuthorizationAuthority(ctx, req.GetResourceScope(), capInferenceAuthorizationManage)
	if err != nil {
		return nil, err
	}
	item, err := authority.ExpireInferenceAuthorizationPolicy(ctx, scope, req.GetInferenceAuthorizationPolicyId(), req.GetReason(), etagFromProto(req.GetPrecondition()), req.GetIdempotencyKey())
	if err != nil {
		return nil, err
	}
	return &adminv1.ExpireInferenceAuthorizationPolicyResponse{Policy: inferenceAuthorizationPolicyToProto(item)}, nil
}

func (s *AdminInferenceService) inferenceAuthorizationAuthority(ctx context.Context, rawScope *commonv1.ResourceScope, capability string) (InferenceAuthorizationAuthority, domaininference.ResourceScope, error) {
	authority, ok := s.inference.(InferenceAuthorizationAuthority)
	if !ok || authority == nil {
		return nil, domaininference.ResourceScope{}, status.Error(codes.FailedPrecondition, "replacement inference authorization authority is unavailable")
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

func inferenceCredentialGrantToProto(item domaininference.InferenceCredentialGrant) *adminv1.InferenceCredentialGrant {
	return &adminv1.InferenceCredentialGrant{InferenceCredentialGrantId: item.ID, Revision: item.Revision, ResourceScope: inferenceScopeToProto(item.ResourceScope), InferenceCredentialId: item.CredentialID, WorkloadScope: inferenceWorkloadScopeToProto(item.WorkloadScope), Operations: operationsToProtoString(item.Operations), UsageModes: workloadModesToProto(item.UsageModes), InferenceProfileVersionIds: append([]string(nil), item.ProfileVersionIDs...), CapabilityVersionIds: append([]string(nil), item.CapabilityVersionIDs...), ActorPrincipalIds: append([]string(nil), item.ActorPrincipalIDs...), OnBehalfOfPrincipalIds: append([]string(nil), item.OnBehalfOfPrincipalIDs...), Priority: item.Priority, State: inferenceAuthorizationStateToProto(item.State), Etag: digestBytes(item.ETag), AuthorizationRevision: digestBytes(item.AuthorizationRevisionToken), CreateTime: timestamppb.New(item.CreateTime), ExpireTime: timestampOrNil(item.ExpireTime), RevokeTime: timestampOrNil(item.RevokeTime), RevokeReason: item.RevokeReason}
}

func inferenceAuthorizationPolicyToProto(item domaininference.InferenceAuthorizationPolicy) *adminv1.InferenceAuthorizationPolicy {
	return &adminv1.InferenceAuthorizationPolicy{InferenceAuthorizationPolicyId: item.ID, Revision: item.Revision, ResourceScope: inferenceScopeToProto(item.ResourceScope), WorkloadScope: inferenceWorkloadScopeToProto(item.WorkloadScope), Operations: operationsToProtoString(item.Operations), UsageModes: workloadModesToProto(item.UsageModes), InferenceProfileVersionIds: append([]string(nil), item.ProfileVersionIDs...), EndpointVersionIds: append([]string(nil), item.EndpointVersionIDs...), ModelVersionIds: append([]string(nil), item.ModelVersionIDs...), CapabilityVersionIds: append([]string(nil), item.CapabilityVersionIDs...), Action: inferencePolicyActionToProto(item.Action), NoInference: item.NoInference, PrivacyRequirement: managedPrivacyRequirementToProto(item.PrivacyRequirement), MaximumInputTokens: item.MaximumInputTokens, MaximumOutputTokens: item.MaximumOutputTokens, MaximumRequestsPerRun: item.MaximumRequestsPerRun, DataClasses: append([]string(nil), item.DataClasses...), Priority: item.Priority, State: inferenceAuthorizationStateToProto(item.State), Etag: digestBytes(item.ETag), AuthorizationRevision: digestBytes(item.AuthorizationRevisionToken), CreateTime: timestamppb.New(item.CreateTime), ExpireTime: timestampOrNil(item.ExpireTime), ExpireReason: item.ExpireReason}
}

func inferenceWorkloadScopeFromProto(value *commonv1.InferenceWorkloadScope) (domaininference.InferenceWorkloadScope, error) {
	if value == nil {
		return domaininference.InferenceWorkloadScope{}, nil
	}
	var scope domaininference.ResourceScope
	if value.GetResourceScope() != nil {
		var err error
		scope, _, err = inferenceResourceScopeFromProto(value.GetResourceScope())
		if err != nil {
			return domaininference.InferenceWorkloadScope{}, err
		}
	}
	return domaininference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: value.GetPrincipalId(), DefinitionVersionID: value.GetDefinitionVersionId(), ProcedureID: value.GetProcedureId(), AutomationID: value.GetAutomationId(), InvocationID: value.GetInvocationId(), RunID: value.GetRunId()}, nil
}

func inferenceWorkloadScopeToProto(value domaininference.InferenceWorkloadScope) *commonv1.InferenceWorkloadScope {
	return &commonv1.InferenceWorkloadScope{ResourceScope: inferenceScopeToProto(value.ResourceScope), PrincipalId: value.PrincipalID, DefinitionVersionId: value.DefinitionVersionID, ProcedureId: value.ProcedureID, AutomationId: value.AutomationID, InvocationId: value.InvocationID, RunId: value.RunID}
}

func inferenceAuthorizationStateFromProto(value commonv1.InferenceAuthorizationState) domaininference.InferenceAuthorizationState {
	if value == commonv1.InferenceAuthorizationState_INFERENCE_AUTHORIZATION_STATE_UNSPECIFIED {
		return ""
	}
	return domaininference.InferenceAuthorizationState(strings.TrimPrefix(value.String(), "INFERENCE_AUTHORIZATION_STATE_"))
}

func inferenceAuthorizationStateToProto(value domaininference.InferenceAuthorizationState) commonv1.InferenceAuthorizationState {
	return commonv1.InferenceAuthorizationState(commonv1.InferenceAuthorizationState_value["INFERENCE_AUTHORIZATION_STATE_"+string(value)])
}

func inferencePolicyActionFromProto(value commonv1.InferencePolicyAction) domaininference.InferencePolicyAction {
	if value == commonv1.InferencePolicyAction_INFERENCE_POLICY_ACTION_UNSPECIFIED {
		return ""
	}
	return domaininference.InferencePolicyAction(strings.TrimPrefix(value.String(), "INFERENCE_POLICY_ACTION_"))
}

func inferencePolicyActionToProto(value domaininference.InferencePolicyAction) commonv1.InferencePolicyAction {
	return commonv1.InferencePolicyAction(commonv1.InferencePolicyAction_value["INFERENCE_POLICY_ACTION_"+string(value)])
}

func operationsToProtoString(values []string) []commonv1.InferenceOperation {
	out := make([]commonv1.InferenceOperation, 0, len(values))
	for _, value := range values {
		out = append(out, operationToProto(value))
	}
	return out
}

func inferenceAuthorizationTimeFromProto(value *timestamppb.Timestamp) time.Time {
	if value == nil {
		return time.Time{}
	}
	return value.AsTime().UTC()
}
