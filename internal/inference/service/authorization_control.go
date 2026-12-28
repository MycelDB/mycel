package service

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// The built-in automation service principal intentionally uses a stable non-UUID ID.
const builtInAutomationPrincipalID = "automation"

var (
	inferenceCredentialGrantNamespace     = uuid.MustParse("2ae2df99-42f8-53d9-b916-eb06a92b4bda")
	inferenceAuthorizationPolicyNamespace = uuid.MustParse("d7837b6f-6846-5e65-804b-e30c9867423c")
)

type CreateInferenceCredentialGrantInput struct {
	ID                     string
	ResourceScope          inference.ResourceScope
	CredentialID           string
	WorkloadScope          inference.InferenceWorkloadScope
	Operations             []string
	UsageModes             []inference.WorkloadMode
	ProfileVersionIDs      []string
	CapabilityVersionIDs   []string
	ActorPrincipalIDs      []string
	OnBehalfOfPrincipalIDs []string
	Priority               int32
	ExpireTime             time.Time
	IdempotencyKey         string
}

type CreateInferenceAuthorizationPolicyInput struct {
	ID                    string
	ResourceScope         inference.ResourceScope
	WorkloadScope         inference.InferenceWorkloadScope
	Operations            []string
	UsageModes            []inference.WorkloadMode
	ProfileVersionIDs     []string
	EndpointVersionIDs    []string
	ModelVersionIDs       []string
	CapabilityVersionIDs  []string
	Action                inference.InferencePolicyAction
	NoInference           bool
	PrivacyRequirement    inference.PrivacyRequirementContract
	MaximumInputTokens    uint32
	MaximumOutputTokens   uint32
	MaximumRequestsPerRun uint32
	DataClasses           []string
	Priority              int32
	ExpireTime            time.Time
	IdempotencyKey        string
}

func (m *Module) CreateInferenceCredentialGrant(ctx context.Context, input CreateInferenceCredentialGrantInput) (inference.InferenceCredentialGrant, error) {
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceCredentialGrantNamespace, input.IdempotencyKey, scopeKey(input.ResourceScope)+"\x00"+input.CredentialID)
	}
	now := time.Now().UTC()
	commandID := inferenceControlCommandID(controlCreateCredentialGrant, input.IdempotencyKey)
	item := inference.InferenceCredentialGrant{ID: input.ID, ResourceScope: input.ResourceScope, CredentialID: input.CredentialID, WorkloadScope: input.WorkloadScope, Operations: append([]string(nil), input.Operations...), UsageModes: append([]inference.WorkloadMode(nil), input.UsageModes...), ProfileVersionIDs: append([]string(nil), input.ProfileVersionIDs...), CapabilityVersionIDs: append([]string(nil), input.CapabilityVersionIDs...), ActorPrincipalIDs: append([]string(nil), input.ActorPrincipalIDs...), OnBehalfOfPrincipalIDs: append([]string(nil), input.OnBehalfOfPrincipalIDs...), Priority: input.Priority, State: inference.InferenceAuthorizationActive, CreateTime: now, UpdateTime: now, ExpireTime: input.ExpireTime}
	if err := normalizeInferenceCredentialGrant(&item, true, now); err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCreateCredentialGrant, CommandID: commandID, At: now, CredentialGrant: &item}
	if result, handled, err := m.replayInferenceCredentialGrantMutation(mutation); handled {
		return result, err
	}
	m.controlMu.RLock()
	state, err := cloneInferenceControlState(m.controlState)
	m.controlMu.RUnlock()
	if err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	if err := prepareInferenceCredentialGrant(&state, &item, true, now); err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	token, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	mutation.AuthorizationToken = token
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	return m.inferenceCredentialGrantCommandResult(commandID)
}

func (m *Module) GetInferenceCredentialGrant(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceCredentialGrant, error) {
	var forwarded inference.InferenceCredentialGrant
	if ok, err := m.forwardControlPlaneRead(ctx, "get_credential_grant", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceCredentialGrant{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.CredentialGrants[strings.TrimSpace(id)]
	if !ok || item.ResourceScope != scope {
		return inference.InferenceCredentialGrant{}, status.Error(codes.NotFound, "inference credential grant not found")
	}
	return effectiveInferenceCredentialGrant(item, time.Now().UTC()), nil
}

func (m *Module) ListInferenceCredentialGrants(ctx context.Context, scope inference.ResourceScope) ([]inference.InferenceCredentialGrant, error) {
	var forwarded []inference.InferenceCredentialGrant
	if ok, err := m.forwardControlPlaneRead(ctx, "list_credential_grants", struct {
		Scope inference.ResourceScope `json:"scope"`
	}{scope}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceCredentialGrant, 0)
	for _, item := range m.controlState.CredentialGrants {
		if item.ResourceScope == scope {
			items = append(items, effectiveInferenceCredentialGrant(item, now))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (m *Module) RevokeInferenceCredentialGrant(ctx context.Context, scope inference.ResourceScope, id, reason, expectedETag, idempotencyKey string) (inference.InferenceCredentialGrant, error) {
	commandID := inferenceControlCommandID(controlRevokeCredentialGrant, idempotencyKey)
	mutation := inferenceControlMutation{Version: 1, Kind: controlRevokeCredentialGrant, CommandID: commandID, At: time.Now().UTC(), VersionID: strings.TrimSpace(id), Scope: scope, Reason: strings.TrimSpace(reason), ExpectedETag: strings.TrimSpace(expectedETag)}
	if result, handled, err := m.replayInferenceCredentialGrantMutation(mutation); handled {
		return result, err
	}
	token, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	mutation.AuthorizationToken = token
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCredentialGrant{}, err
	}
	return m.inferenceCredentialGrantCommandResult(commandID)
}

func (m *Module) CreateInferenceAuthorizationPolicy(ctx context.Context, input CreateInferenceAuthorizationPolicyInput) (inference.InferenceAuthorizationPolicy, error) {
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceAuthorizationPolicyNamespace, input.IdempotencyKey, scopeKey(input.ResourceScope)+"\x00"+string(input.Action))
	}
	now := time.Now().UTC()
	commandID := inferenceControlCommandID(controlCreateAuthorizationPolicy, input.IdempotencyKey)
	item := inference.InferenceAuthorizationPolicy{ID: input.ID, ResourceScope: input.ResourceScope, WorkloadScope: input.WorkloadScope, Operations: append([]string(nil), input.Operations...), UsageModes: append([]inference.WorkloadMode(nil), input.UsageModes...), ProfileVersionIDs: append([]string(nil), input.ProfileVersionIDs...), EndpointVersionIDs: append([]string(nil), input.EndpointVersionIDs...), ModelVersionIDs: append([]string(nil), input.ModelVersionIDs...), CapabilityVersionIDs: append([]string(nil), input.CapabilityVersionIDs...), Action: input.Action, NoInference: input.NoInference, PrivacyRequirement: input.PrivacyRequirement, MaximumInputTokens: input.MaximumInputTokens, MaximumOutputTokens: input.MaximumOutputTokens, MaximumRequestsPerRun: input.MaximumRequestsPerRun, DataClasses: append([]string(nil), input.DataClasses...), Priority: input.Priority, State: inference.InferenceAuthorizationActive, CreateTime: now, UpdateTime: now, ExpireTime: input.ExpireTime}
	if err := normalizeInferenceAuthorizationPolicy(&item, true, now); err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCreateAuthorizationPolicy, CommandID: commandID, At: now, AuthorizationPolicy: &item}
	if result, handled, err := m.replayInferenceAuthorizationPolicyMutation(mutation); handled {
		return result, err
	}
	m.controlMu.RLock()
	state, err := cloneInferenceControlState(m.controlState)
	m.controlMu.RUnlock()
	if err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	if err := prepareInferenceAuthorizationPolicy(&state, &item, true, now); err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	token, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	mutation.AuthorizationToken = token
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	return m.inferenceAuthorizationPolicyCommandResult(commandID)
}

func (m *Module) GetInferenceAuthorizationPolicy(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceAuthorizationPolicy, error) {
	var forwarded inference.InferenceAuthorizationPolicy
	if ok, err := m.forwardControlPlaneRead(ctx, "get_authorization_policy", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.AuthorizationPolicies[strings.TrimSpace(id)]
	if !ok || item.ResourceScope != scope {
		return inference.InferenceAuthorizationPolicy{}, status.Error(codes.NotFound, "inference authorization policy not found")
	}
	return effectiveInferenceAuthorizationPolicy(item, time.Now().UTC()), nil
}

func (m *Module) ListInferenceAuthorizationPolicies(ctx context.Context, scope inference.ResourceScope) ([]inference.InferenceAuthorizationPolicy, error) {
	var forwarded []inference.InferenceAuthorizationPolicy
	if ok, err := m.forwardControlPlaneRead(ctx, "list_authorization_policies", struct {
		Scope inference.ResourceScope `json:"scope"`
	}{scope}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceAuthorizationPolicy, 0)
	for _, item := range m.controlState.AuthorizationPolicies {
		if item.ResourceScope == scope {
			items = append(items, effectiveInferenceAuthorizationPolicy(item, now))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (m *Module) ExpireInferenceAuthorizationPolicy(ctx context.Context, scope inference.ResourceScope, id, reason, expectedETag, idempotencyKey string) (inference.InferenceAuthorizationPolicy, error) {
	commandID := inferenceControlCommandID(controlExpireAuthorizationPolicy, idempotencyKey)
	mutation := inferenceControlMutation{Version: 1, Kind: controlExpireAuthorizationPolicy, CommandID: commandID, At: time.Now().UTC(), VersionID: strings.TrimSpace(id), Scope: scope, Reason: strings.TrimSpace(reason), ExpectedETag: strings.TrimSpace(expectedETag)}
	if result, handled, err := m.replayInferenceAuthorizationPolicyMutation(mutation); handled {
		return result, err
	}
	token, err := newOpaqueInferenceAuthorizationToken()
	if err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	mutation.AuthorizationToken = token
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceAuthorizationPolicy{}, err
	}
	return m.inferenceAuthorizationPolicyCommandResult(commandID)
}

func applyInferenceAuthorizationMutation(state *inferenceControlState, mutation inferenceControlMutation, nextRevision uint64) (bool, error) {
	switch mutation.Kind {
	case controlCreateCredentialGrant, controlRevokeCredentialGrant, controlCreateAuthorizationPolicy, controlExpireAuthorizationPolicy:
		if !validOpaqueInferenceAuthorizationToken(mutation.AuthorizationToken) {
			return true, status.Error(codes.InvalidArgument, "opaque inference authorization revision token is required")
		}
	}
	switch mutation.Kind {
	case controlCreateCredentialGrant:
		if mutation.CredentialGrant == nil {
			return true, status.Error(codes.InvalidArgument, "inference credential grant is required")
		}
		item := cloneInferenceCredentialGrant(*mutation.CredentialGrant)
		item.CreateTime, item.UpdateTime = mutation.At, mutation.At
		if _, ok := state.CredentialGrants[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference credential grant already exists")
		}
		if err := prepareInferenceCredentialGrant(state, &item, true, mutation.At); err != nil {
			return true, err
		}
		item.Revision = 1
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = advanceInferenceAuthorizationState(state, item.WorkloadScope.ResourceScope, mutation.AuthorizationToken)
		item.AuthorizationRevisionToken = mutation.AuthorizationToken
		item.ETag = inferenceCredentialGrantETag(item)
		state.CredentialGrants[item.ID] = item
		state.GrantCommandResults[mutation.CommandID] = cloneInferenceCredentialGrant(item)
		return true, nil
	case controlRevokeCredentialGrant:
		item, ok := state.CredentialGrants[mutation.VersionID]
		if !ok || item.ResourceScope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference credential grant not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference credential grant etag precondition changed")
		}
		if item.State == inference.InferenceAuthorizationRevoked {
			return true, status.Error(codes.FailedPrecondition, "inference credential grant is already revoked")
		}
		if mutation.Reason == "" || len(mutation.Reason) > 512 {
			return true, status.Error(codes.InvalidArgument, "bounded inference credential grant revocation reason is required")
		}
		item.Revision++
		item.State, item.RevokeReason, item.RevokeTime = inference.InferenceAuthorizationRevoked, mutation.Reason, mutation.At
		item.UpdateRevision, item.UpdateTime = nextRevision, mutation.At
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = advanceInferenceAuthorizationState(state, item.WorkloadScope.ResourceScope, mutation.AuthorizationToken)
		item.AuthorizationRevisionToken = mutation.AuthorizationToken
		item.ETag = inferenceCredentialGrantETag(item)
		state.CredentialGrants[item.ID] = item
		state.GrantCommandResults[mutation.CommandID] = cloneInferenceCredentialGrant(item)
		return true, nil
	case controlCreateAuthorizationPolicy:
		if mutation.AuthorizationPolicy == nil {
			return true, status.Error(codes.InvalidArgument, "inference authorization policy is required")
		}
		item := cloneInferenceAuthorizationPolicy(*mutation.AuthorizationPolicy)
		item.CreateTime, item.UpdateTime = mutation.At, mutation.At
		if _, ok := state.AuthorizationPolicies[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference authorization policy already exists")
		}
		if err := prepareInferenceAuthorizationPolicy(state, &item, true, mutation.At); err != nil {
			return true, err
		}
		item.Revision = 1
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = advanceInferenceAuthorizationState(state, item.WorkloadScope.ResourceScope, mutation.AuthorizationToken)
		item.AuthorizationRevisionToken = mutation.AuthorizationToken
		item.ETag = inferenceAuthorizationPolicyETag(item)
		state.AuthorizationPolicies[item.ID] = item
		state.PolicyCommandResults[mutation.CommandID] = cloneInferenceAuthorizationPolicy(item)
		return true, nil
	case controlExpireAuthorizationPolicy:
		item, ok := state.AuthorizationPolicies[mutation.VersionID]
		if !ok || item.ResourceScope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference authorization policy not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference authorization policy etag precondition changed")
		}
		if item.State != inference.InferenceAuthorizationActive {
			return true, status.Error(codes.FailedPrecondition, "only active inference authorization policies may be expired")
		}
		if mutation.Reason == "" || len(mutation.Reason) > 512 {
			return true, status.Error(codes.InvalidArgument, "bounded inference authorization policy expiration reason is required")
		}
		item.Revision++
		item.State, item.ExpireReason, item.ExpireTime = inference.InferenceAuthorizationExpired, mutation.Reason, mutation.At
		item.UpdateRevision, item.UpdateTime = nextRevision, mutation.At
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = advanceInferenceAuthorizationState(state, item.WorkloadScope.ResourceScope, mutation.AuthorizationToken)
		item.AuthorizationRevisionToken = mutation.AuthorizationToken
		item.ETag = inferenceAuthorizationPolicyETag(item)
		state.AuthorizationPolicies[item.ID] = item
		state.PolicyCommandResults[mutation.CommandID] = cloneInferenceAuthorizationPolicy(item)
		return true, nil
	default:
		return applyInferenceAttemptMutation(state, mutation, nextRevision)
	}
}

func normalizeInferenceCredentialGrant(item *inference.InferenceCredentialGrant, requireOperational bool, now time.Time) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "inference credential grant is required")
	}
	item.ID = strings.TrimSpace(item.ID)
	item.CredentialID = strings.TrimSpace(item.CredentialID)
	if _, err := uuid.Parse(item.ID); err != nil {
		return status.Error(codes.InvalidArgument, "inference credential grant id must be a UUID")
	}
	if _, err := uuid.Parse(item.CredentialID); err != nil {
		return status.Error(codes.InvalidArgument, "inference credential id must be a UUID")
	}
	if err := validateInferenceScope(item.ResourceScope); err != nil {
		return err
	}
	if err := normalizeInferenceWorkloadScope(item.ResourceScope, &item.WorkloadScope); err != nil {
		return err
	}
	item.Operations = normalizeAuthorizationOperations(item.Operations)
	item.UsageModes = normalizeAuthorizationUsageModes(item.UsageModes)
	item.ProfileVersionIDs = normalizeAuthorizationStrings(item.ProfileVersionIDs)
	item.CapabilityVersionIDs = normalizeAuthorizationStrings(item.CapabilityVersionIDs)
	item.ActorPrincipalIDs = normalizeAuthorizationStrings(item.ActorPrincipalIDs)
	item.OnBehalfOfPrincipalIDs = normalizeAuthorizationStrings(item.OnBehalfOfPrincipalIDs)
	if err := validateAuthorizationUUIDs(item.ProfileVersionIDs, item.CapabilityVersionIDs, item.OnBehalfOfPrincipalIDs); err != nil {
		return err
	}
	if err := validateInferenceActorPrincipalIDs(item.ActorPrincipalIDs); err != nil {
		return err
	}
	if len(item.Operations) == 0 || len(item.UsageModes) == 0 || len(item.ActorPrincipalIDs) == 0 {
		return status.Error(codes.InvalidArgument, "credential grant credential, operations, usage modes and actor principals are required")
	}
	if item.WorkloadScope.PrincipalID != "" && !stringListContainsExact(item.ActorPrincipalIDs, item.WorkloadScope.PrincipalID) {
		return status.Error(codes.InvalidArgument, "credential grant workload principal must be one of the actor principals")
	}
	if err := validateAuthorizationOperations(item.Operations); err != nil {
		return err
	}
	if err := validateWorkloadModes(item.UsageModes); err != nil {
		return err
	}
	if !item.ExpireTime.IsZero() && requireOperational && !item.ExpireTime.After(now) {
		return status.Error(codes.InvalidArgument, "credential grant expire_time must be in the future")
	}
	item.State = inference.InferenceAuthorizationActive
	return nil
}

func normalizeInferenceAuthorizationPolicy(item *inference.InferenceAuthorizationPolicy, requireOperational bool, now time.Time) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "inference authorization policy is required")
	}
	item.ID = strings.TrimSpace(item.ID)
	if _, err := uuid.Parse(item.ID); err != nil {
		return status.Error(codes.InvalidArgument, "inference authorization policy id must be a UUID")
	}
	if err := validateInferenceScope(item.ResourceScope); err != nil {
		return err
	}
	if err := normalizeInferenceWorkloadScope(item.ResourceScope, &item.WorkloadScope); err != nil {
		return err
	}
	item.Operations = normalizeAuthorizationOperations(item.Operations)
	item.UsageModes = normalizeAuthorizationUsageModes(item.UsageModes)
	item.ProfileVersionIDs = normalizeAuthorizationStrings(item.ProfileVersionIDs)
	item.EndpointVersionIDs = normalizeAuthorizationStrings(item.EndpointVersionIDs)
	item.ModelVersionIDs = normalizeAuthorizationStrings(item.ModelVersionIDs)
	item.CapabilityVersionIDs = normalizeAuthorizationStrings(item.CapabilityVersionIDs)
	if err := validateAuthorizationUUIDs(item.ProfileVersionIDs, item.EndpointVersionIDs, item.ModelVersionIDs, item.CapabilityVersionIDs); err != nil {
		return err
	}
	item.DataClasses = normalizeAuthorizationStrings(item.DataClasses)
	item.PrivacyRequirement.AllowedPrivacyClasses = normalizeAuthorizationStrings(item.PrivacyRequirement.AllowedPrivacyClasses)
	item.Action = inference.InferencePolicyAction(strings.ToUpper(strings.TrimSpace(string(item.Action))))
	if item.NoInference {
		item.Action = inference.InferencePolicyDeny
	}
	switch item.Action {
	case inference.InferencePolicyAllow, inference.InferencePolicyRestrict:
		if len(item.Operations) == 0 || len(item.UsageModes) == 0 {
			return status.Error(codes.InvalidArgument, "positive inference authorization policies require operations and usage modes")
		}
	case inference.InferencePolicyDeny:
	default:
		return status.Error(codes.InvalidArgument, "inference authorization policy action is required")
	}
	if err := validateAuthorizationOperations(item.Operations); err != nil {
		return err
	}
	if len(item.UsageModes) > 0 {
		if err := validateWorkloadModes(item.UsageModes); err != nil {
			return err
		}
	}
	if !item.ExpireTime.IsZero() && requireOperational && !item.ExpireTime.After(now) {
		return status.Error(codes.InvalidArgument, "authorization policy expire_time must be in the future")
	}
	for _, privacyClass := range item.PrivacyRequirement.AllowedPrivacyClasses {
		switch privacyClass {
		case "LOCAL_ONLY", "PRIVATE", "THIRD_PARTY":
		default:
			return status.Error(codes.InvalidArgument, "authorization policy privacy class is unsupported")
		}
	}
	item.State = inference.InferenceAuthorizationActive
	return nil
}

func prepareInferenceCredentialGrant(state *inferenceControlState, item *inference.InferenceCredentialGrant, requireOperational bool, now time.Time) error {
	if err := normalizeInferenceCredentialGrant(item, requireOperational, now); err != nil {
		return err
	}
	credential, ok := state.Credentials[item.CredentialID]
	if !ok || credential.Scope != item.ResourceScope || (requireOperational && (!credential.DeleteTime.IsZero() || credential.Status == inference.ManagedCredentialRevoked)) {
		return status.Error(codes.FailedPrecondition, "credential grant credential is unavailable")
	}
	for _, id := range item.ProfileVersionIDs {
		profile, ok := state.ProfileVersions[id]
		if !ok || profile.Scope != item.ResourceScope || (requireOperational && (profile.Lifecycle == catalogmodel.LifecycleRetired || profile.Lifecycle == catalogmodel.LifecycleDeleted)) {
			return status.Error(codes.FailedPrecondition, "credential grant profile version is unavailable")
		}
		if !stringListContainsExact(item.Operations, profile.Operation) || !profileReferencesCredential(profile, item.CredentialID) || !workloadModesContainAll(profile.UsageModes, item.UsageModes) {
			return status.Error(codes.FailedPrecondition, "credential grant profile version is incompatible with the credential, operations or usage modes")
		}
	}
	for _, id := range item.CapabilityVersionIDs {
		capability, ok := state.CatalogVersions[id]
		if !ok || capability.Scope != item.ResourceScope || capability.Kind != inference.CatalogResourceCapability || capability.Capability == nil || (requireOperational && (capability.Lifecycle == catalogmodel.LifecycleRetired || capability.Lifecycle == catalogmodel.LifecycleDeleted)) || !stringListContainsExact(item.Operations, capability.Capability.Operation) {
			return status.Error(codes.FailedPrecondition, "credential grant capability version is unavailable or incompatible")
		}
	}
	item.State = inference.InferenceAuthorizationActive
	return nil
}

func prepareInferenceAuthorizationPolicy(state *inferenceControlState, item *inference.InferenceAuthorizationPolicy, requireOperational bool, now time.Time) error {
	if err := normalizeInferenceAuthorizationPolicy(item, requireOperational, now); err != nil {
		return err
	}
	for _, id := range item.ProfileVersionIDs {
		profile, ok := state.ProfileVersions[id]
		if !ok || profile.Scope != item.ResourceScope || (requireOperational && (profile.Lifecycle == catalogmodel.LifecycleRetired || profile.Lifecycle == catalogmodel.LifecycleDeleted)) {
			return status.Error(codes.FailedPrecondition, "authorization policy profile version is unavailable")
		}
		if (len(item.Operations) > 0 && !stringListContainsExact(item.Operations, profile.Operation)) || (len(item.UsageModes) > 0 && !workloadModesContainAll(profile.UsageModes, item.UsageModes)) {
			return status.Error(codes.FailedPrecondition, "authorization policy profile version is incompatible with the operations or usage modes")
		}
	}
	if err := validateAuthorizationCatalogRefs(state, item.ResourceScope, inference.CatalogResourceEndpoint, item.EndpointVersionIDs, requireOperational); err != nil {
		return err
	}
	if err := validateAuthorizationCatalogRefs(state, item.ResourceScope, inference.CatalogResourceModel, item.ModelVersionIDs, requireOperational); err != nil {
		return err
	}
	if err := validateAuthorizationCatalogRefs(state, item.ResourceScope, inference.CatalogResourceCapability, item.CapabilityVersionIDs, requireOperational); err != nil {
		return err
	}
	for _, id := range item.CapabilityVersionIDs {
		capability := state.CatalogVersions[id]
		if len(item.Operations) > 0 && (capability.Capability == nil || !stringListContainsExact(item.Operations, capability.Capability.Operation)) {
			return status.Error(codes.FailedPrecondition, "authorization policy capability version is incompatible with the operations")
		}
	}
	item.State = inference.InferenceAuthorizationActive
	return nil
}

func validateAuthorizationCatalogRefs(state *inferenceControlState, scope inference.ResourceScope, kind inference.CatalogResourceKind, ids []string, requireOperational bool) error {
	for _, id := range ids {
		version, ok := state.CatalogVersions[id]
		if !ok || version.Scope != scope || version.Kind != kind || (requireOperational && (version.Lifecycle == catalogmodel.LifecycleRetired || version.Lifecycle == catalogmodel.LifecycleDeleted)) {
			return status.Errorf(codes.FailedPrecondition, "authorization policy %s version is unavailable", kind)
		}
	}
	return nil
}

func normalizeInferenceWorkloadScope(resourceScope inference.ResourceScope, value *inference.InferenceWorkloadScope) error {
	if value == nil {
		return status.Error(codes.InvalidArgument, "inference workload scope is required")
	}
	if value.ResourceScope == (inference.ResourceScope{}) {
		value.ResourceScope = resourceScope
	}
	if err := validateInferenceScope(value.ResourceScope); err != nil {
		return err
	}
	if !inferenceScopeContains(resourceScope, value.ResourceScope) {
		return status.Error(codes.InvalidArgument, "inference workload resource scope must be within the owning resource scope")
	}
	value.PrincipalID = strings.TrimSpace(value.PrincipalID)
	value.DefinitionVersionID = strings.TrimSpace(value.DefinitionVersionID)
	value.ProcedureID = strings.TrimSpace(value.ProcedureID)
	value.AutomationID = strings.TrimSpace(value.AutomationID)
	value.InvocationID = strings.TrimSpace(value.InvocationID)
	value.RunID = strings.TrimSpace(value.RunID)
	if value.PrincipalID != "" {
		if err := validateInferenceActorPrincipalID(value.PrincipalID); err != nil {
			return err
		}
	}
	if err := validateAuthorizationUUIDs(nonEmptyAuthorizationValues(value.DefinitionVersionID, value.ProcedureID, value.AutomationID, value.InvocationID, value.RunID)); err != nil {
		return err
	}
	return nil
}

func inferenceScopeContains(owner, target inference.ResourceScope) bool {
	if owner.SpaceID == "" {
		return true
	}
	if owner.SpaceID != target.SpaceID {
		return false
	}
	return owner.DomainID == "" || owner.DomainID == target.DomainID
}

func inferenceAuthorizationReferencesVersion(state inferenceControlState, versionID string) bool {
	for _, grant := range state.CredentialGrants {
		if grant.State != inference.InferenceAuthorizationActive {
			continue
		}
		if stringListContainsExact(grant.ProfileVersionIDs, versionID) || stringListContainsExact(grant.CapabilityVersionIDs, versionID) {
			return true
		}
	}
	for _, policy := range state.AuthorizationPolicies {
		if policy.State != inference.InferenceAuthorizationActive {
			continue
		}
		if stringListContainsExact(policy.ProfileVersionIDs, versionID) || stringListContainsExact(policy.EndpointVersionIDs, versionID) || stringListContainsExact(policy.ModelVersionIDs, versionID) || stringListContainsExact(policy.CapabilityVersionIDs, versionID) {
			return true
		}
	}
	for _, attempt := range state.InferenceAttempts {
		if isTerminalInferenceAttemptState(attempt.State) {
			continue
		}
		if attempt.ProfileVersionID == versionID || attempt.EndpointVersionID == versionID || attempt.ModelVersionID == versionID || attempt.CapabilityVersionID == versionID || attempt.BudgetPolicyVersionID == versionID {
			return true
		}
	}
	return false
}

func validateAuthorizationOperations(values []string) error {
	for _, value := range values {
		switch value {
		case string(inference.OperationEmbeddings), string(inference.OperationChat), string(inference.OperationRerank), string(inference.OperationSummarize), string(inference.OperationClassify), string(inference.OperationImageAnalysis):
		default:
			return status.Error(codes.InvalidArgument, "inference authorization operation is unsupported")
		}
	}
	return nil
}

func normalizeAuthorizationOperations(values []string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		out = append(out, strings.ToLower(strings.TrimSpace(value)))
	}
	return normalizeAuthorizationStrings(out)
}

func normalizeAuthorizationUsageModes(values []inference.WorkloadMode) []inference.WorkloadMode {
	seen := map[inference.WorkloadMode]bool{}
	out := make([]inference.WorkloadMode, 0, len(values))
	for _, value := range values {
		value = inference.WorkloadMode(strings.ToUpper(strings.TrimSpace(string(value))))
		if value != "" && !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func nonEmptyAuthorizationValues(values ...string) []string {
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value != "" {
			out = append(out, value)
		}
	}
	return out
}

func validateAuthorizationUUIDs(groups ...[]string) error {
	for _, values := range groups {
		for _, value := range values {
			if _, err := uuid.Parse(value); err != nil {
				return status.Error(codes.InvalidArgument, "inference authorization references must be UUIDs")
			}
		}
	}
	return nil
}

func validateInferenceActorPrincipalID(value string) error {
	value = strings.TrimSpace(value)
	if value == builtInAutomationPrincipalID {
		return nil
	}
	if _, err := uuid.Parse(value); err != nil {
		return status.Error(codes.InvalidArgument, "inference actor principal must be a UUID or the built-in automation principal")
	}
	return nil
}

func validateInferenceActorPrincipalIDs(values []string) error {
	for _, value := range values {
		if err := validateInferenceActorPrincipalID(value); err != nil {
			return err
		}
	}
	return nil
}

func normalizeAuthorizationStrings(values []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value != "" && !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	sort.Strings(out)
	return out
}

func stringListContainsExact(values []string, target string) bool {
	index := sort.SearchStrings(values, target)
	return index < len(values) && values[index] == target
}

func workloadModesContainAll(available, required []inference.WorkloadMode) bool {
	for _, requiredMode := range required {
		found := false
		for _, availableMode := range available {
			if availableMode == requiredMode {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func profileReferencesCredential(item inference.InferenceProfileVersion, credentialID string) bool {
	for _, target := range item.RoutePolicy.OrderedTargets {
		if target.CredentialID == credentialID {
			return true
		}
	}
	return false
}

func effectiveInferenceCredentialGrant(item inference.InferenceCredentialGrant, now time.Time) inference.InferenceCredentialGrant {
	item = cloneInferenceCredentialGrant(item)
	if item.State == inference.InferenceAuthorizationActive && !item.ExpireTime.IsZero() && !now.Before(item.ExpireTime) {
		item.State = inference.InferenceAuthorizationExpired
	}
	return item
}

func effectiveInferenceAuthorizationPolicy(item inference.InferenceAuthorizationPolicy, now time.Time) inference.InferenceAuthorizationPolicy {
	item = cloneInferenceAuthorizationPolicy(item)
	if item.State == inference.InferenceAuthorizationActive && !item.ExpireTime.IsZero() && !now.Before(item.ExpireTime) {
		item.State = inference.InferenceAuthorizationExpired
	}
	return item
}

func inferenceCredentialGrantETag(item inference.InferenceCredentialGrant) string {
	item.ETag = ""
	return inferenceControlHash(item)
}

func inferenceAuthorizationPolicyETag(item inference.InferenceAuthorizationPolicy) string {
	item.ETag = ""
	return inferenceControlHash(item)
}

func cloneInferenceCredentialGrant(item inference.InferenceCredentialGrant) inference.InferenceCredentialGrant {
	return cloneJSON(item)
}
func cloneInferenceAuthorizationPolicy(item inference.InferenceAuthorizationPolicy) inference.InferenceAuthorizationPolicy {
	return cloneJSON(item)
}

func (m *Module) replayInferenceCredentialGrantMutation(mutation inferenceControlMutation) (inference.InferenceCredentialGrant, bool, error) {
	digest := inferenceControlDigest(mutation)
	m.controlMu.RLock()
	existing, ok := m.controlState.AppliedCommands[mutation.CommandID]
	result, hasResult := m.controlState.GrantCommandResults[mutation.CommandID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceCredentialGrant{}, false, nil
	}
	if existing != digest {
		return inference.InferenceCredentialGrant{}, true, status.Error(codes.AlreadyExists, "idempotency key was already used with a different inference credential grant command")
	}
	if !hasResult {
		return inference.InferenceCredentialGrant{}, true, status.Error(codes.Internal, "inference credential grant command result is unavailable")
	}
	return cloneInferenceCredentialGrant(result), true, nil
}

func (m *Module) inferenceCredentialGrantCommandResult(commandID string) (inference.InferenceCredentialGrant, error) {
	m.controlMu.RLock()
	result, ok := m.controlState.GrantCommandResults[commandID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceCredentialGrant{}, status.Error(codes.Internal, "inference credential grant command result is unavailable")
	}
	return cloneInferenceCredentialGrant(result), nil
}

func (m *Module) replayInferenceAuthorizationPolicyMutation(mutation inferenceControlMutation) (inference.InferenceAuthorizationPolicy, bool, error) {
	digest := inferenceControlDigest(mutation)
	m.controlMu.RLock()
	existing, ok := m.controlState.AppliedCommands[mutation.CommandID]
	result, hasResult := m.controlState.PolicyCommandResults[mutation.CommandID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceAuthorizationPolicy{}, false, nil
	}
	if existing != digest {
		return inference.InferenceAuthorizationPolicy{}, true, status.Error(codes.AlreadyExists, "idempotency key was already used with a different inference authorization policy command")
	}
	if !hasResult {
		return inference.InferenceAuthorizationPolicy{}, true, status.Error(codes.Internal, "inference authorization policy command result is unavailable")
	}
	return cloneInferenceAuthorizationPolicy(result), true, nil
}

func (m *Module) inferenceAuthorizationPolicyCommandResult(commandID string) (inference.InferenceAuthorizationPolicy, error) {
	m.controlMu.RLock()
	result, ok := m.controlState.PolicyCommandResults[commandID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceAuthorizationPolicy{}, status.Error(codes.Internal, "inference authorization policy command result is unavailable")
	}
	return cloneInferenceAuthorizationPolicy(result), nil
}

func validateInferenceAuthorizationResourcesState(state inferenceControlState) error {
	for id, item := range state.CredentialGrants {
		if id != item.ID || item.Revision == 0 || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.ETag != inferenceCredentialGrantETag(item) || !validOpaqueInferenceAuthorizationToken(item.AuthorizationRevisionToken) || item.GlobalAuthorizationRevision == 0 || item.GlobalAuthorizationRevision > state.AuthorizationRevision || (item.WorkloadScope.ResourceScope.SpaceID == "" && item.SpaceAuthorizationRevision != 0) || (item.WorkloadScope.ResourceScope.SpaceID != "" && (item.SpaceAuthorizationRevision == 0 || item.SpaceAuthorizationRevision > state.SpaceAuthorizationRevisions[item.WorkloadScope.ResourceScope.SpaceID])) {
			return fmt.Errorf("inference credential grant %s has invalid identity, revisions or etag", id)
		}
		candidate := cloneInferenceCredentialGrant(item)
		if err := prepareInferenceCredentialGrant(&state, &candidate, false, time.Time{}); err != nil {
			return fmt.Errorf("inference credential grant %s is invalid: %w", id, err)
		}
		if item.State != inference.InferenceAuthorizationActive && item.State != inference.InferenceAuthorizationRevoked {
			return fmt.Errorf("inference credential grant %s has invalid authoritative state", id)
		}
	}
	for id, item := range state.AuthorizationPolicies {
		if id != item.ID || item.Revision == 0 || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.ETag != inferenceAuthorizationPolicyETag(item) || !validOpaqueInferenceAuthorizationToken(item.AuthorizationRevisionToken) || item.GlobalAuthorizationRevision == 0 || item.GlobalAuthorizationRevision > state.AuthorizationRevision || (item.WorkloadScope.ResourceScope.SpaceID == "" && item.SpaceAuthorizationRevision != 0) || (item.WorkloadScope.ResourceScope.SpaceID != "" && (item.SpaceAuthorizationRevision == 0 || item.SpaceAuthorizationRevision > state.SpaceAuthorizationRevisions[item.WorkloadScope.ResourceScope.SpaceID])) {
			return fmt.Errorf("inference authorization policy %s has invalid identity, revisions or etag", id)
		}
		candidate := cloneInferenceAuthorizationPolicy(item)
		if err := prepareInferenceAuthorizationPolicy(&state, &candidate, false, time.Time{}); err != nil {
			return fmt.Errorf("inference authorization policy %s is invalid: %w", id, err)
		}
		if item.State != inference.InferenceAuthorizationActive && item.State != inference.InferenceAuthorizationExpired {
			return fmt.Errorf("inference authorization policy %s has invalid authoritative state", id)
		}
	}
	for commandID, result := range state.GrantCommandResults {
		if state.AppliedCommands[commandID] == "" || result.ID == "" || result.ETag != inferenceCredentialGrantETag(result) {
			return fmt.Errorf("invalid inference credential grant command result %s", commandID)
		}
	}
	for commandID, result := range state.PolicyCommandResults {
		if state.AppliedCommands[commandID] == "" || result.ID == "" || result.ETag != inferenceAuthorizationPolicyETag(result) {
			return fmt.Errorf("invalid inference authorization policy command result %s", commandID)
		}
	}
	return validateInferenceAttemptState(state)
}
