package service

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	inferenceProfileNamespace        = uuid.MustParse("7fe87563-878f-5538-a71a-99c377aa0b5c")
	inferenceProfileVersionNamespace = uuid.MustParse("3ab24d83-d5c1-53ac-a22e-56ccb6f75066")
	inferenceBudgetNamespace         = uuid.MustParse("c81ce05a-13fd-514f-bb87-5502f57eff18")
	inferenceBudgetVersionNamespace  = uuid.MustParse("f335bfc7-e71b-55db-b1e5-bad46f88f380")
)

type CreateInferenceProfileInput struct {
	ID             string
	Scope          inference.ResourceScope
	Key            string
	DisplayName    string
	Description    string
	Labels         map[string]string
	IdempotencyKey string
}

type CreateInferenceProfileVersionInput struct {
	ID                        string
	ProfileID                 string
	Scope                     inference.ResourceScope
	Operation                 string
	UsageModes                []inference.WorkloadMode
	EmbeddingTypeID           string
	EmbeddingTypeFingerprint  string
	EmbeddingTypeUsageClaimID string
	ModelVersionID            string
	Preprocessing             inference.PreprocessingContract
	Output                    inference.OutputContract
	PrivacyRequirement        inference.PrivacyRequirementContract
	RoutePolicy               inference.RoutePolicyContract
	BudgetPolicyVersionID     string
	DefaultParameters         map[string]catalogmodel.ParameterValue
	ExpectedETag              string
	IdempotencyKey            string
}

type CreateInferenceBudgetPolicyInput struct {
	ID             string
	Scope          inference.ResourceScope
	Key            string
	DisplayName    string
	Description    string
	Labels         map[string]string
	IdempotencyKey string
}

type CreateInferenceBudgetPolicyVersionInput struct {
	ID             string
	PolicyID       string
	Scope          inference.ResourceScope
	Operations     []string
	UsageModes     []inference.WorkloadMode
	Limits         inference.BudgetLimitsContract
	ExpectedETag   string
	IdempotencyKey string
}

func (m *Module) CreateInferenceProfile(ctx context.Context, input CreateInferenceProfileInput) (inference.InferenceProfile, error) {
	now := time.Now().UTC()
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceProfileNamespace, input.IdempotencyKey, scopeKey(input.Scope)+"\x00"+input.Key)
	}
	item := inference.InferenceProfile{ID: input.ID, Scope: input.Scope, Key: strings.TrimSpace(input.Key), DisplayName: strings.TrimSpace(input.DisplayName), Description: strings.TrimSpace(input.Description), Labels: cloneControlLabels(input.Labels), CreateTime: now, UpdateTime: now}
	if err := validateManagedRoot(item.ID, item.Scope, item.Key, item.DisplayName); err != nil {
		return inference.InferenceProfile{}, err
	}
	item.ETag = inferenceProfileETag(item)
	if err := m.submitInferenceControlMutation(ctx, inferenceControlMutation{Version: 1, Kind: controlCreateProfile, CommandID: inferenceControlCommandID(controlCreateProfile, input.IdempotencyKey), At: now, Profile: &item}); err != nil {
		return inference.InferenceProfile{}, err
	}
	return m.GetInferenceProfile(ctx, input.Scope, item.ID)
}

func (m *Module) GetInferenceProfile(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceProfile, error) {
	var forwarded inference.InferenceProfile
	if ok, err := m.forwardControlPlaneRead(ctx, "get_profile", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceProfile{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceProfile{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.Profiles[strings.TrimSpace(id)]
	if !ok || item.Scope != scope {
		return inference.InferenceProfile{}, status.Error(codes.NotFound, "inference profile not found")
	}
	return cloneInferenceProfile(item), nil
}

func (m *Module) ListInferenceProfiles(ctx context.Context, scope inference.ResourceScope, includeDeleted bool) ([]inference.InferenceProfile, error) {
	var forwarded []inference.InferenceProfile
	if ok, err := m.forwardControlPlaneRead(ctx, "list_profiles", struct {
		Scope          inference.ResourceScope `json:"scope"`
		IncludeDeleted bool                    `json:"include_deleted"`
	}{scope, includeDeleted}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceProfile, 0)
	for _, item := range m.controlState.Profiles {
		if item.Scope == scope && (includeDeleted || item.DeleteTime.IsZero()) {
			items = append(items, cloneInferenceProfile(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (m *Module) CreateInferenceProfileVersion(ctx context.Context, input CreateInferenceProfileVersionInput) (inference.InferenceProfileVersion, error) {
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceProfileVersionNamespace, input.IdempotencyKey, input.ProfileID+"\x00"+input.EmbeddingTypeUsageClaimID)
	}
	now := time.Now().UTC()
	item := inference.InferenceProfileVersion{ID: input.ID, ProfileID: input.ProfileID, Scope: input.Scope, Operation: input.Operation, UsageModes: append([]inference.WorkloadMode(nil), input.UsageModes...), EmbeddingTypeID: input.EmbeddingTypeID, EmbeddingTypeFingerprint: input.EmbeddingTypeFingerprint, EmbeddingTypeUsageClaimID: input.EmbeddingTypeUsageClaimID, ModelVersionID: input.ModelVersionID, Preprocessing: input.Preprocessing, Output: input.Output, PrivacyRequirement: input.PrivacyRequirement, RoutePolicy: input.RoutePolicy, BudgetPolicyVersionID: input.BudgetPolicyVersionID, DefaultParameters: cloneControlParameters(input.DefaultParameters), Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, CreateTime: now, UpdateTime: now}
	m.controlMu.RLock()
	state, err := cloneInferenceControlState(m.controlState)
	m.controlMu.RUnlock()
	if err != nil {
		return inference.InferenceProfileVersion{}, err
	}
	if err := prepareInferenceProfileVersion(&state, &item, true); err != nil {
		return inference.InferenceProfileVersion{}, err
	}
	if err := m.submitInferenceControlMutation(ctx, inferenceControlMutation{Version: 1, Kind: controlCreateProfileVersion, CommandID: inferenceControlCommandID(controlCreateProfileVersion, input.IdempotencyKey), At: now, ProfileVersion: &item, ExpectedETag: strings.TrimSpace(input.ExpectedETag)}); err != nil {
		return inference.InferenceProfileVersion{}, err
	}
	return m.GetInferenceProfileVersion(ctx, input.Scope, item.ID)
}

func (m *Module) GetInferenceProfileVersion(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceProfileVersion, error) {
	var forwarded inference.InferenceProfileVersion
	if ok, err := m.forwardControlPlaneRead(ctx, "get_profile_version", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceProfileVersion{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		if forwarder := m.managedQueryForwarderFor(ctx); forwarder != nil {
			return forwarder.ForwardManagedQueryProfile(ctx, scope, id)
		}
		return inference.InferenceProfileVersion{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.ProfileVersions[strings.TrimSpace(id)]
	if !ok || item.Scope != scope {
		return inference.InferenceProfileVersion{}, status.Error(codes.NotFound, "inference profile version not found")
	}
	return cloneInferenceProfileVersion(item), nil
}

func (m *Module) ListInferenceProfileVersions(ctx context.Context, scope inference.ResourceScope, profileID string) ([]inference.InferenceProfileVersion, error) {
	var forwarded []inference.InferenceProfileVersion
	if ok, err := m.forwardControlPlaneRead(ctx, "list_profile_versions", struct {
		Scope     inference.ResourceScope `json:"scope"`
		ProfileID string                  `json:"profile_id"`
	}{scope, profileID}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceProfileVersion, 0)
	for _, item := range m.controlState.ProfileVersions {
		if item.Scope == scope && item.ProfileID == profileID {
			items = append(items, cloneInferenceProfileVersion(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Version < items[j].Version })
	return items, nil
}

func (m *Module) ActivateInferenceProfileVersion(ctx context.Context, scope inference.ResourceScope, versionID, expectedETag, idempotencyKey string) (inference.InferenceProfile, inference.InferenceProfileVersion, error) {
	mutation := inferenceControlMutation{Version: 1, Kind: controlActivateProfileVersion, CommandID: inferenceControlCommandID(controlActivateProfileVersion, idempotencyKey), At: time.Now().UTC(), VersionID: strings.TrimSpace(versionID), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag)}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceProfile{}, inference.InferenceProfileVersion{}, err
	}
	version, err := m.GetInferenceProfileVersion(ctx, scope, versionID)
	if err != nil {
		return inference.InferenceProfile{}, inference.InferenceProfileVersion{}, err
	}
	profile, err := m.GetInferenceProfile(ctx, scope, version.ProfileID)
	return profile, version, err
}

func (m *Module) SetInferenceProfileVersionLifecycle(ctx context.Context, scope inference.ResourceScope, versionID string, target catalogmodel.Lifecycle, expectedETag, idempotencyKey string) (inference.InferenceProfileVersion, error) {
	mutation := inferenceControlMutation{Version: 1, Kind: controlSetProfileVersionLifecycle, CommandID: inferenceControlCommandID(controlSetProfileVersionLifecycle, idempotencyKey), At: time.Now().UTC(), VersionID: strings.TrimSpace(versionID), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag), TargetLifecycle: target}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceProfileVersion{}, err
	}
	return m.GetInferenceProfileVersion(ctx, scope, versionID)
}

func (m *Module) DeleteInferenceProfile(ctx context.Context, scope inference.ResourceScope, profileID, expectedETag, idempotencyKey string) (inference.InferenceProfile, []catalogmodel.LocalClaimTombstone, error) {
	mutation := inferenceControlMutation{Version: 1, Kind: controlDeleteProfile, CommandID: inferenceControlCommandID(controlDeleteProfile, idempotencyKey), At: time.Now().UTC(), VersionID: strings.TrimSpace(profileID), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag)}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceProfile{}, nil, err
	}
	profile, err := m.GetInferenceProfile(ctx, scope, profileID)
	if err != nil {
		return inference.InferenceProfile{}, nil, err
	}
	m.controlMu.RLock()
	tombstones := make([]catalogmodel.LocalClaimTombstone, 0)
	for _, version := range m.controlState.ProfileVersions {
		if version.ProfileID == profileID && version.EmbeddingTypeUsageClaimID != "" {
			if tombstone, ok := m.controlState.ClaimTombstones[version.EmbeddingTypeUsageClaimID]; ok {
				tombstones = append(tombstones, tombstone)
			}
		}
	}
	m.controlMu.RUnlock()
	return profile, tombstones, nil
}

func (m *Module) GetInferenceProfileClaim(ctx context.Context, scope inference.ResourceScope, claimID string) (catalogmodel.LocalClaimTombstone, error) {
	if err := validateInferenceScope(scope); err != nil {
		return catalogmodel.LocalClaimTombstone{}, err
	}
	claimID = strings.TrimSpace(claimID)
	if claimID == "" {
		return catalogmodel.LocalClaimTombstone{}, status.Error(codes.InvalidArgument, "usage claim id is required")
	}
	var forwarded catalogmodel.LocalClaimTombstone
	if ok, err := m.forwardControlPlaneRead(ctx, "get_profile_claim", struct {
		Scope   inference.ResourceScope `json:"scope"`
		ClaimID string                  `json:"claim_id"`
	}{scope, claimID}, &forwarded); err != nil {
		return catalogmodel.LocalClaimTombstone{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return catalogmodel.LocalClaimTombstone{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	if tombstone, ok := m.controlState.ClaimTombstones[claimID]; ok {
		if tombstone.Root.SpaceID != scope.SpaceID || tombstone.Root.DomainID != scope.DomainID {
			return catalogmodel.LocalClaimTombstone{}, status.Error(codes.NotFound, "inference profile usage claim root not found")
		}
		return tombstone, nil
	}
	for _, version := range m.controlState.ProfileVersions {
		if version.EmbeddingTypeUsageClaimID != claimID || version.Scope != scope {
			continue
		}
		return catalogmodel.LocalClaimTombstone{UsageClaimID: claimID, EmbeddingTypeID: version.EmbeddingTypeID, EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Root: catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: version.ProfileID, VersionID: version.ID, SpaceID: version.Scope.SpaceID, DomainID: version.Scope.DomainID}, State: catalogmodel.LocalClaimBound, CreateTime: version.CreateTime, UpdateTime: version.UpdateTime}, nil
	}
	return catalogmodel.LocalClaimTombstone{}, status.Error(codes.NotFound, "inference profile usage claim root not found")
}

func (m *Module) RecordAbandonedInferenceProfileClaim(ctx context.Context, scope inference.ResourceScope, tombstone catalogmodel.LocalClaimTombstone, idempotencyKey string) error {
	tombstone.State = catalogmodel.LocalClaimAbandoned
	if tombstone.CreateTime.IsZero() {
		tombstone.CreateTime = time.Now().UTC()
	}
	tombstone.UpdateTime = tombstone.CreateTime
	return m.submitInferenceControlMutation(ctx, inferenceControlMutation{Version: 1, Kind: controlRecordClaimTombstone, CommandID: inferenceControlCommandID(controlRecordClaimTombstone, idempotencyKey), At: tombstone.UpdateTime, Scope: scope, ClaimTombstone: &tombstone})
}

func (m *Module) ListInferenceProfileUsage(ctx context.Context, scope inference.ResourceScope, profileID, versionID string) ([]catalogmodel.UsageReference, error) {
	var forwarded []catalogmodel.UsageReference
	if ok, err := m.forwardControlPlaneRead(ctx, "list_profile_usage", struct {
		Scope     inference.ResourceScope `json:"scope"`
		ProfileID string                  `json:"profile_id"`
		VersionID string                  `json:"version_id"`
	}{scope, profileID, versionID}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]catalogmodel.UsageReference, 0)
	for _, usage := range m.controlState.Usage {
		if usage.Owner.ResourceType == "inference_profile_version" && usage.Owner.ResourceID == profileID && (versionID == "" || usage.Owner.VersionID == versionID) && usage.Owner.SpaceID == scope.SpaceID && usage.Owner.DomainID == scope.DomainID {
			items = append(items, usage)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		return schemaLikeDependencyKey(items[i].Owner) < schemaLikeDependencyKey(items[j].Owner)
	})
	return items, nil
}

func (m *Module) CreateInferenceBudgetPolicy(ctx context.Context, input CreateInferenceBudgetPolicyInput) (inference.InferenceBudgetPolicy, error) {
	now := time.Now().UTC()
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceBudgetNamespace, input.IdempotencyKey, scopeKey(input.Scope)+"\x00"+input.Key)
	}
	item := inference.InferenceBudgetPolicy{ID: input.ID, Scope: input.Scope, Key: strings.TrimSpace(input.Key), DisplayName: strings.TrimSpace(input.DisplayName), Description: strings.TrimSpace(input.Description), Labels: cloneControlLabels(input.Labels), CreateTime: now, UpdateTime: now}
	if err := validateManagedRoot(item.ID, item.Scope, item.Key, item.DisplayName); err != nil {
		return inference.InferenceBudgetPolicy{}, err
	}
	item.ETag = inferenceBudgetPolicyETag(item)
	if err := m.submitInferenceControlMutation(ctx, inferenceControlMutation{Version: 1, Kind: controlCreateBudgetPolicy, CommandID: inferenceControlCommandID(controlCreateBudgetPolicy, input.IdempotencyKey), At: now, BudgetPolicy: &item}); err != nil {
		return inference.InferenceBudgetPolicy{}, err
	}
	return m.GetInferenceBudgetPolicy(ctx, input.Scope, item.ID)
}

func (m *Module) GetInferenceBudgetPolicy(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceBudgetPolicy, error) {
	var forwarded inference.InferenceBudgetPolicy
	if ok, err := m.forwardControlPlaneRead(ctx, "get_budget_policy", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceBudgetPolicy{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceBudgetPolicy{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.BudgetPolicies[id]
	if !ok || item.Scope != scope {
		return inference.InferenceBudgetPolicy{}, status.Error(codes.NotFound, "inference budget policy not found")
	}
	return cloneInferenceBudgetPolicy(item), nil
}

func (m *Module) ListInferenceBudgetPolicies(ctx context.Context, scope inference.ResourceScope) ([]inference.InferenceBudgetPolicy, error) {
	var forwarded []inference.InferenceBudgetPolicy
	if ok, err := m.forwardControlPlaneRead(ctx, "list_budget_policies", struct {
		Scope inference.ResourceScope `json:"scope"`
	}{scope}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceBudgetPolicy, 0)
	for _, item := range m.controlState.BudgetPolicies {
		if item.Scope == scope {
			items = append(items, cloneInferenceBudgetPolicy(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (m *Module) CreateInferenceBudgetPolicyVersion(ctx context.Context, input CreateInferenceBudgetPolicyVersionInput) (inference.InferenceBudgetPolicyVersion, error) {
	if input.ID == "" {
		input.ID = deterministicControlID(inferenceBudgetVersionNamespace, input.IdempotencyKey, input.PolicyID)
	}
	now := time.Now().UTC()
	item := inference.InferenceBudgetPolicyVersion{ID: input.ID, PolicyID: input.PolicyID, Scope: input.Scope, Operations: append([]string(nil), input.Operations...), UsageModes: append([]inference.WorkloadMode(nil), input.UsageModes...), Limits: input.Limits, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, CreateTime: now, UpdateTime: now}
	m.controlMu.RLock()
	state, err := cloneInferenceControlState(m.controlState)
	m.controlMu.RUnlock()
	if err != nil {
		return inference.InferenceBudgetPolicyVersion{}, err
	}
	if err := prepareInferenceBudgetVersion(&state, &item); err != nil {
		return inference.InferenceBudgetPolicyVersion{}, err
	}
	if err := m.submitInferenceControlMutation(ctx, inferenceControlMutation{Version: 1, Kind: controlCreateBudgetVersion, CommandID: inferenceControlCommandID(controlCreateBudgetVersion, input.IdempotencyKey), At: now, BudgetPolicyVersion: &item, ExpectedETag: strings.TrimSpace(input.ExpectedETag)}); err != nil {
		return inference.InferenceBudgetPolicyVersion{}, err
	}
	return m.GetInferenceBudgetPolicyVersion(ctx, input.Scope, item.ID)
}

func (m *Module) GetInferenceBudgetPolicyVersion(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceBudgetPolicyVersion, error) {
	var forwarded inference.InferenceBudgetPolicyVersion
	if ok, err := m.forwardControlPlaneRead(ctx, "get_budget_policy_version", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceBudgetPolicyVersion{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceBudgetPolicyVersion{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.BudgetPolicyVersions[id]
	if !ok || item.Scope != scope {
		return inference.InferenceBudgetPolicyVersion{}, status.Error(codes.NotFound, "inference budget policy version not found")
	}
	return cloneInferenceBudgetPolicyVersion(item), nil
}

func (m *Module) ListInferenceBudgetPolicyVersions(ctx context.Context, scope inference.ResourceScope, policyID string) ([]inference.InferenceBudgetPolicyVersion, error) {
	var forwarded []inference.InferenceBudgetPolicyVersion
	if ok, err := m.forwardControlPlaneRead(ctx, "list_budget_policy_versions", struct {
		Scope    inference.ResourceScope `json:"scope"`
		PolicyID string                  `json:"policy_id"`
	}{scope, policyID}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceBudgetPolicyVersion, 0)
	for _, item := range m.controlState.BudgetPolicyVersions {
		if item.Scope == scope && item.PolicyID == policyID {
			items = append(items, cloneInferenceBudgetPolicyVersion(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Version < items[j].Version })
	return items, nil
}

func (m *Module) ActivateInferenceBudgetPolicyVersion(ctx context.Context, scope inference.ResourceScope, versionID, expectedETag, idempotencyKey string) (inference.InferenceBudgetPolicy, inference.InferenceBudgetPolicyVersion, error) {
	mutation := inferenceControlMutation{Version: 1, Kind: controlActivateBudgetVersion, CommandID: inferenceControlCommandID(controlActivateBudgetVersion, idempotencyKey), At: time.Now().UTC(), VersionID: strings.TrimSpace(versionID), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag)}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceBudgetPolicy{}, inference.InferenceBudgetPolicyVersion{}, err
	}
	version, err := m.GetInferenceBudgetPolicyVersion(ctx, scope, versionID)
	if err != nil {
		return inference.InferenceBudgetPolicy{}, inference.InferenceBudgetPolicyVersion{}, err
	}
	policy, err := m.GetInferenceBudgetPolicy(ctx, scope, version.PolicyID)
	return policy, version, err
}

func applyManagedInferenceControlMutation(state *inferenceControlState, mutation inferenceControlMutation, nextRevision uint64) (bool, error) {
	switch mutation.Kind {
	case controlCreateProfile:
		if mutation.Profile == nil {
			return true, status.Error(codes.InvalidArgument, "inference profile is required")
		}
		item := cloneInferenceProfile(*mutation.Profile)
		if _, ok := state.Profiles[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference profile already exists")
		}
		for _, existing := range state.Profiles {
			if existing.Scope == item.Scope && existing.DeleteTime.IsZero() && strings.EqualFold(existing.Key, item.Key) {
				return true, status.Error(codes.AlreadyExists, "inference profile key already exists")
			}
		}
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		item.ETag = inferenceProfileETag(item)
		state.Profiles[item.ID] = item
		return true, nil
	case controlCreateProfileVersion:
		if mutation.ProfileVersion == nil {
			return true, status.Error(codes.InvalidArgument, "inference profile version is required")
		}
		item := cloneInferenceProfileVersion(*mutation.ProfileVersion)
		parent, ok := state.Profiles[item.ProfileID]
		if !ok || parent.Scope != item.Scope || !parent.DeleteTime.IsZero() {
			return true, status.Error(codes.NotFound, "inference profile not found")
		}
		if mutation.ExpectedETag != "" && parent.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference profile etag precondition changed")
		}
		if _, ok := state.ProfileVersions[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference profile version already exists")
		}
		if err := prepareInferenceProfileVersion(state, &item, true); err != nil {
			return true, err
		}
		for _, existing := range state.ProfileVersions {
			if existing.ProfileID == item.ProfileID && existing.Version >= item.Version {
				item.Version = existing.Version + 1
			}
		}
		if item.Version == 0 {
			item.Version = 1
		}
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		item.ETag = inferenceProfileVersionETag(item)
		state.ProfileVersions[item.ID] = item
		return true, nil
	case controlActivateProfileVersion:
		item, ok := state.ProfileVersions[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference profile version not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference profile version etag precondition changed")
		}
		if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady {
			return true, status.Error(codes.FailedPrecondition, "only ready active inference profile versions may be activated")
		}
		if err := validateInferenceProfileDependencies(state, item); err != nil {
			return true, err
		}
		parent := state.Profiles[item.ProfileID]
		parent.ActiveVersionID, parent.UpdateRevision, parent.UpdateTime = item.ID, nextRevision, mutation.At
		parent.ETag = inferenceProfileETag(parent)
		state.Profiles[parent.ID] = parent
		return true, nil
	case controlSetProfileVersionLifecycle:
		item, ok := state.ProfileVersions[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference profile version not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference profile version etag precondition changed")
		}
		if err := validateLifecycleTransition(item.Lifecycle, mutation.TargetLifecycle); err != nil {
			return true, err
		}
		if mutation.TargetLifecycle == catalogmodel.LifecycleRetired && (hasManagedUsage(state.Usage, "inference_profile_version", item.ProfileID, item.ID) || inferenceAuthorizationReferencesVersion(*state, item.ID)) {
			return true, status.Error(codes.FailedPrecondition, "inference profile version is still in use")
		}
		if mutation.TargetLifecycle == catalogmodel.LifecycleRetired {
			parent := state.Profiles[item.ProfileID]
			if parent.ActiveVersionID == item.ID {
				parent.ActiveVersionID, parent.UpdateRevision, parent.UpdateTime = "", nextRevision, mutation.At
				parent.ETag = inferenceProfileETag(parent)
				state.Profiles[parent.ID] = parent
			}
		}
		item.Lifecycle, item.UpdateRevision, item.UpdateTime = mutation.TargetLifecycle, nextRevision, mutation.At
		item.ETag = inferenceProfileVersionETag(item)
		state.ProfileVersions[item.ID] = item
		return true, nil
	case controlDeleteProfile:
		item, ok := state.Profiles[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference profile not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference profile etag precondition changed")
		}
		for id, version := range state.ProfileVersions {
			if version.ProfileID != item.ID {
				continue
			}
			if version.Lifecycle != catalogmodel.LifecycleRetired || hasManagedUsage(state.Usage, "inference_profile_version", item.ID, id) {
				return true, status.Error(codes.FailedPrecondition, "all inference profile versions must be unused and retired before deletion")
			}
			version.Lifecycle, version.UpdateRevision, version.UpdateTime = catalogmodel.LifecycleDeleted, nextRevision, mutation.At
			version.ETag = inferenceProfileVersionETag(version)
			state.ProfileVersions[id] = version
			if version.EmbeddingTypeUsageClaimID != "" {
				tombstone := catalogmodel.LocalClaimTombstone{UsageClaimID: version.EmbeddingTypeUsageClaimID, EmbeddingTypeID: version.EmbeddingTypeID, EmbeddingTypeFingerprint: version.EmbeddingTypeFingerprint, Root: catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: item.ID, VersionID: version.ID, SpaceID: item.Scope.SpaceID, DomainID: item.Scope.DomainID}, State: catalogmodel.LocalClaimDeleted, CreateTime: mutation.At, UpdateTime: mutation.At}
				state.ClaimTombstones[tombstone.UsageClaimID] = tombstone
			}
		}
		item.ActiveVersionID, item.UpdateRevision, item.UpdateTime, item.DeleteTime = "", nextRevision, mutation.At, mutation.At
		item.ETag = inferenceProfileETag(item)
		state.Profiles[item.ID] = item
		return true, nil
	case controlRecordClaimTombstone:
		if mutation.ClaimTombstone == nil || mutation.ClaimTombstone.UsageClaimID == "" {
			return true, status.Error(codes.InvalidArgument, "profile claim tombstone is required")
		}
		tombstone := *mutation.ClaimTombstone
		if tombstone.Root.SpaceID != mutation.Scope.SpaceID || tombstone.Root.DomainID != mutation.Scope.DomainID {
			return true, status.Error(codes.InvalidArgument, "profile claim tombstone scope mismatch")
		}
		state.ClaimTombstones[tombstone.UsageClaimID] = tombstone
		return true, nil
	case controlCreateBudgetPolicy:
		if mutation.BudgetPolicy == nil {
			return true, status.Error(codes.InvalidArgument, "inference budget policy is required")
		}
		item := cloneInferenceBudgetPolicy(*mutation.BudgetPolicy)
		if _, ok := state.BudgetPolicies[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference budget policy already exists")
		}
		for _, existing := range state.BudgetPolicies {
			if existing.Scope == item.Scope && strings.EqualFold(existing.Key, item.Key) {
				return true, status.Error(codes.AlreadyExists, "inference budget policy key already exists")
			}
		}
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		item.ETag = inferenceBudgetPolicyETag(item)
		state.BudgetPolicies[item.ID] = item
		return true, nil
	case controlCreateBudgetVersion:
		if mutation.BudgetPolicyVersion == nil {
			return true, status.Error(codes.InvalidArgument, "inference budget policy version is required")
		}
		item := cloneInferenceBudgetPolicyVersion(*mutation.BudgetPolicyVersion)
		parent, ok := state.BudgetPolicies[item.PolicyID]
		if !ok || parent.Scope != item.Scope {
			return true, status.Error(codes.NotFound, "inference budget policy not found")
		}
		if mutation.ExpectedETag != "" && parent.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference budget policy etag precondition changed")
		}
		if _, ok := state.BudgetPolicyVersions[item.ID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference budget policy version already exists")
		}
		if err := prepareInferenceBudgetVersion(state, &item); err != nil {
			return true, err
		}
		for _, existing := range state.BudgetPolicyVersions {
			if existing.PolicyID == item.PolicyID && existing.Version >= item.Version {
				item.Version = existing.Version + 1
			}
		}
		if item.Version == 0 {
			item.Version = 1
		}
		item.CreateRevision, item.UpdateRevision = nextRevision, nextRevision
		item.ETag = inferenceBudgetVersionETag(item)
		state.BudgetPolicyVersions[item.ID] = item
		return true, nil
	case controlActivateBudgetVersion:
		item, ok := state.BudgetPolicyVersions[mutation.VersionID]
		if !ok || item.Scope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference budget policy version not found")
		}
		if mutation.ExpectedETag != "" && item.ETag != mutation.ExpectedETag {
			return true, status.Error(codes.Aborted, "inference budget policy version etag precondition changed")
		}
		if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady {
			return true, status.Error(codes.FailedPrecondition, "only ready active inference budget policy versions may be activated")
		}
		candidate := cloneInferenceBudgetPolicyVersion(item)
		if err := prepareInferenceBudgetVersion(state, &candidate); err != nil || candidate.StructuralFingerprint != item.StructuralFingerprint {
			return true, status.Error(codes.FailedPrecondition, "inference budget policy dependencies changed")
		}
		parent := state.BudgetPolicies[item.PolicyID]
		parent.ActiveVersionID, parent.UpdateRevision, parent.UpdateTime = item.ID, nextRevision, mutation.At
		parent.ETag = inferenceBudgetPolicyETag(parent)
		state.BudgetPolicies[parent.ID] = parent
		return true, nil
	default:
		return applyInferenceCredentialMutation(state, mutation, nextRevision)
	}
}

func prepareInferenceProfileVersion(state *inferenceControlState, item *inference.InferenceProfileVersion, requireOperationalCredentials bool) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "inference profile version is required")
	}
	item.ID = strings.TrimSpace(item.ID)
	item.ProfileID = strings.TrimSpace(item.ProfileID)
	item.Operation = strings.ToLower(strings.TrimSpace(item.Operation))
	item.EmbeddingTypeID = strings.TrimSpace(item.EmbeddingTypeID)
	item.EmbeddingTypeFingerprint = strings.TrimSpace(item.EmbeddingTypeFingerprint)
	item.EmbeddingTypeUsageClaimID = strings.TrimSpace(item.EmbeddingTypeUsageClaimID)
	item.ModelVersionID = strings.TrimSpace(item.ModelVersionID)
	item.BudgetPolicyVersionID = strings.TrimSpace(item.BudgetPolicyVersionID)
	for index := range item.PrivacyRequirement.AllowedPrivacyClasses {
		item.PrivacyRequirement.AllowedPrivacyClasses[index] = strings.ToUpper(strings.TrimSpace(item.PrivacyRequirement.AllowedPrivacyClasses[index]))
	}
	for index := range item.RoutePolicy.OrderedTargets {
		target := &item.RoutePolicy.OrderedTargets[index]
		target.EndpointVersionID = strings.TrimSpace(target.EndpointVersionID)
		target.ModelVersionID = strings.TrimSpace(target.ModelVersionID)
		target.CapabilityVersionID = strings.TrimSpace(target.CapabilityVersionID)
		target.CredentialID = strings.TrimSpace(target.CredentialID)
	}
	if item.ID == "" || item.ProfileID == "" {
		return status.Error(codes.InvalidArgument, "inference profile and version identities are required")
	}
	if err := validateInferenceScope(item.Scope); err != nil {
		return err
	}
	if _, err := uuid.Parse(item.ID); err != nil {
		return status.Error(codes.InvalidArgument, "inference profile version id must be a UUID")
	}
	if _, err := uuid.Parse(item.ProfileID); err != nil {
		return status.Error(codes.InvalidArgument, "inference profile id must be a UUID")
	}
	if len(item.UsageModes) == 0 || item.Operation == "" || item.ModelVersionID == "" {
		return status.Error(codes.InvalidArgument, "profile operation, usage modes and model version are required")
	}
	switch item.Operation {
	case string(inference.OperationEmbeddings), string(inference.OperationChat), string(inference.OperationRerank), string(inference.OperationSummarize), string(inference.OperationClassify), string(inference.OperationImageAnalysis):
	default:
		return status.Error(codes.InvalidArgument, "profile operation is unsupported")
	}
	if err := validateWorkloadModes(item.UsageModes); err != nil {
		return err
	}
	privacyClasses := map[string]bool{}
	for _, privacyClass := range item.PrivacyRequirement.AllowedPrivacyClasses {
		switch privacyClass {
		case "LOCAL_ONLY", "PRIVATE", "THIRD_PARTY":
		default:
			return status.Error(codes.InvalidArgument, "unsupported profile privacy class")
		}
		if privacyClasses[privacyClass] {
			return status.Error(codes.InvalidArgument, "profile privacy classes must be unique")
		}
		privacyClasses[privacyClass] = true
	}
	model, ok := state.CatalogVersions[item.ModelVersionID]
	if !ok || model.Scope != item.Scope || model.Kind != inference.CatalogResourceModel || model.Lifecycle != catalogmodel.LifecycleActive || model.Readiness != catalogmodel.ReadinessReady {
		return status.Error(codes.FailedPrecondition, "profile model version is unavailable")
	}
	if err := validateCapabilityModelCompatibility(inference.CapabilityVersionContract{Operation: item.Operation}, model); err != nil {
		return err
	}
	if item.Preprocessing.StructuralFingerprint == "" || item.Preprocessing.StructuralFingerprint != model.Model.Preprocessing.StructuralFingerprint || item.Output.StructuralFingerprint == "" || item.Output.StructuralFingerprint != model.Model.Output.StructuralFingerprint || inferenceControlHash(item.Preprocessing) != inferenceControlHash(model.Model.Preprocessing) || inferenceControlHash(item.Output) != inferenceControlHash(model.Model.Output) {
		return status.Error(codes.FailedPrecondition, "profile preprocessing and output contracts must exactly match the model version")
	}
	if item.Operation == string(inference.OperationEmbeddings) {
		if item.EmbeddingTypeID == "" || item.EmbeddingTypeFingerprint == "" || item.EmbeddingTypeUsageClaimID == "" || model.Model.EmbeddingTypeID != item.EmbeddingTypeID || model.Model.EmbeddingTypeFingerprint != item.EmbeddingTypeFingerprint {
			return status.Error(codes.FailedPrecondition, "embedding profile must persist an exact embedding type and usage claim")
		}
	} else if item.EmbeddingTypeID != "" || item.EmbeddingTypeFingerprint != "" || item.EmbeddingTypeUsageClaimID != "" {
		return status.Error(codes.InvalidArgument, "non-embedding profiles cannot declare embedding type claims")
	}
	if len(item.RoutePolicy.OrderedTargets) == 0 || item.RoutePolicy.MaximumAttempts == 0 {
		return status.Error(codes.InvalidArgument, "profile route policy requires targets and maximum_attempts")
	}
	seenPriority := map[uint32]bool{}
	previousPriority := uint32(0)
	dependencies := []catalogmodel.ResolvedDependency{{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_model_version", ResourceID: model.ResourceID, VersionID: model.ID, SpaceID: model.Scope.SpaceID, DomainID: model.Scope.DomainID}, StructuralFingerprint: model.StructuralFingerprint, DependencyKind: "model_version"}}
	if item.EmbeddingTypeID != "" {
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: item.EmbeddingTypeID}, StructuralFingerprint: item.EmbeddingTypeFingerprint, DependencyKind: "embedding_type"})
	}
	for index, target := range item.RoutePolicy.OrderedTargets {
		if target.Priority == 0 {
			return status.Error(codes.InvalidArgument, "profile route target priority must be positive")
		}
		if seenPriority[target.Priority] || (index > 0 && target.Priority <= previousPriority) {
			return status.Error(codes.InvalidArgument, "profile route target priorities must be unique and strictly increasing")
		}
		seenPriority[target.Priority], previousPriority = true, target.Priority
		endpoint, endpointOK := state.CatalogVersions[target.EndpointVersionID]
		capability, capabilityOK := state.CatalogVersions[target.CapabilityVersionID]
		if !endpointOK || endpoint.Kind != inference.CatalogResourceEndpoint || endpoint.Scope != item.Scope || endpoint.Lifecycle != catalogmodel.LifecycleActive || endpoint.Readiness != catalogmodel.ReadinessReady || endpoint.Endpoint == nil {
			return status.Error(codes.FailedPrecondition, "profile route endpoint version is unavailable")
		}
		if target.CredentialID == "" {
			if !endpointSupportsCredentialAuth(endpoint.Endpoint.CredentialAuthTypes, inference.CredentialAuthNone) {
				return status.Error(codes.FailedPrecondition, "profile route endpoint requires an authoritative credential")
			}
		} else {
			credential, ok := state.Credentials[target.CredentialID]
			if !ok || credential.Scope != item.Scope || !credential.DeleteTime.IsZero() || credential.EndpointID != endpoint.ResourceID || !endpointSupportsCredentialAuth(endpoint.Endpoint.CredentialAuthTypes, credential.AuthType) {
				return status.Error(codes.FailedPrecondition, "profile route credential is incompatible with the endpoint")
			}
			if requireOperationalCredentials && credential.Status != inference.ManagedCredentialActive {
				return status.Error(codes.FailedPrecondition, "profile route credential is not active")
			}
			dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_credential", ResourceID: credential.ID, SpaceID: credential.Scope.SpaceID, DomainID: credential.Scope.DomainID}, StructuralFingerprint: inferenceCredentialBindingFingerprint(credential), DependencyKind: "route_credential"})
		}
		if target.ModelVersionID != item.ModelVersionID || !capabilityOK || capability.Kind != inference.CatalogResourceCapability || capability.Scope != item.Scope || capability.Lifecycle != catalogmodel.LifecycleActive || capability.Readiness != catalogmodel.ReadinessReady || capability.Capability == nil || capability.Capability.EndpointVersionID != target.EndpointVersionID || capability.Capability.ModelVersionID != target.ModelVersionID || capability.Capability.Operation != item.Operation {
			return status.Error(codes.FailedPrecondition, "profile route target is incompatible with the pinned model and operation")
		}
		if index == 0 {
			item.ParameterDefinitions = append([]inference.ParameterDefinition(nil), capability.Capability.ParameterDefinitions...)
		} else if inferenceControlHash(item.ParameterDefinitions) != inferenceControlHash(capability.Capability.ParameterDefinitions) {
			return status.Error(codes.FailedPrecondition, "profile route capabilities must expose identical parameter definitions")
		}
		if item.PrivacyRequirement.RequireLocalEndpoint && endpoint.Endpoint.NetworkClass != "LOCAL" {
			return status.Error(codes.FailedPrecondition, "profile privacy requirement requires a local endpoint")
		}
		if item.PrivacyRequirement.DisallowThirdParty && endpoint.Endpoint.PrivacyClass == "THIRD_PARTY" {
			return status.Error(codes.FailedPrecondition, "profile privacy requirement disallows third-party endpoints")
		}
		if len(item.PrivacyRequirement.AllowedPrivacyClasses) > 0 {
			allowed := false
			for _, privacyClass := range item.PrivacyRequirement.AllowedPrivacyClasses {
				if string(privacyClass) == endpoint.Endpoint.PrivacyClass {
					allowed = true
					break
				}
			}
			if !allowed {
				return status.Error(codes.FailedPrecondition, "profile route endpoint privacy class is not allowed")
			}
		}
		dependencies = append(dependencies,
			catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_endpoint_version", ResourceID: endpoint.ResourceID, VersionID: endpoint.ID, SpaceID: endpoint.Scope.SpaceID, DomainID: endpoint.Scope.DomainID}, StructuralFingerprint: endpoint.StructuralFingerprint, DependencyKind: "route_endpoint"},
			catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_capability_version", ResourceID: capability.ResourceID, VersionID: capability.ID, SpaceID: capability.Scope.SpaceID, DomainID: capability.Scope.DomainID}, StructuralFingerprint: capability.StructuralFingerprint, DependencyKind: "route_capability"})
	}
	definitions, err := validateInferenceParameterDefinitions(item.ParameterDefinitions)
	if err != nil {
		return err
	}
	for name, value := range item.DefaultParameters {
		definition, ok := definitions[name]
		if !ok {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q is not defined by the route capability", name)
		}
		if definition.Sensitive {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q is sensitive and cannot be persisted", name)
		}
		if err := validateManagedParameterValue(name, definition, value); err != nil {
			return err
		}
	}
	if item.BudgetPolicyVersionID != "" {
		budget, ok := state.BudgetPolicyVersions[item.BudgetPolicyVersionID]
		if !ok || budget.Scope != item.Scope || budget.Lifecycle != catalogmodel.LifecycleActive || budget.Readiness != catalogmodel.ReadinessReady {
			return status.Error(codes.FailedPrecondition, "profile budget policy version is unavailable")
		}
		operationAllowed := false
		for _, operation := range budget.Operations {
			if operation == item.Operation {
				operationAllowed = true
				break
			}
		}
		if !operationAllowed {
			return status.Error(codes.FailedPrecondition, "profile operation is not allowed by the budget policy version")
		}
		budgetModes := map[inference.WorkloadMode]bool{}
		for _, mode := range budget.UsageModes {
			budgetModes[mode] = true
		}
		for _, mode := range item.UsageModes {
			if !budgetModes[mode] {
				return status.Error(codes.FailedPrecondition, "profile usage mode is not allowed by the budget policy version")
			}
		}
		if budget.Limits.MaximumAttempts > 0 && int64(item.RoutePolicy.MaximumAttempts) > budget.Limits.MaximumAttempts {
			return status.Error(codes.FailedPrecondition, "profile route attempts exceed the budget policy version")
		}
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_budget_policy_version", ResourceID: budget.PolicyID, VersionID: budget.ID, SpaceID: budget.Scope.SpaceID, DomainID: budget.Scope.DomainID}, StructuralFingerprint: budget.StructuralFingerprint, DependencyKind: "budget_policy_version"})
	}
	item.RoutePolicy.StructuralFingerprint = inferenceControlHash(item.RoutePolicy.OrderedTargets)
	item.ResolvedDependencies = dedupeResolvedDependencies(dependencies)
	item.StructuralFingerprint = inferenceProfileVersionFingerprint(*item)
	item.ETag = inferenceProfileVersionETag(*item)
	return nil
}

func validateInferenceProfileDependencies(state *inferenceControlState, item inference.InferenceProfileVersion) error {
	candidate := cloneInferenceProfileVersion(item)
	if err := prepareInferenceProfileVersion(state, &candidate, true); err != nil {
		return err
	}
	if candidate.StructuralFingerprint != item.StructuralFingerprint {
		return status.Error(codes.FailedPrecondition, "inference profile dependencies changed")
	}
	return nil
}

func prepareInferenceBudgetVersion(state *inferenceControlState, item *inference.InferenceBudgetPolicyVersion) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "budget policy version is required")
	}
	item.ID = strings.TrimSpace(item.ID)
	item.PolicyID = strings.TrimSpace(item.PolicyID)
	for index := range item.Operations {
		item.Operations[index] = strings.ToLower(strings.TrimSpace(item.Operations[index]))
	}
	item.Limits.BatchingMode = strings.ToUpper(strings.TrimSpace(item.Limits.BatchingMode))
	item.Limits.Currency = strings.ToUpper(strings.TrimSpace(item.Limits.Currency))
	item.Limits.PriceDefinitionVersionID = strings.TrimSpace(item.Limits.PriceDefinitionVersionID)
	if item.ID == "" || item.PolicyID == "" || len(item.Operations) == 0 || len(item.UsageModes) == 0 {
		return status.Error(codes.InvalidArgument, "budget policy version identities, operations and usage modes are required")
	}
	if err := validateInferenceScope(item.Scope); err != nil {
		return err
	}
	if err := validateWorkloadModes(item.UsageModes); err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, operation := range item.Operations {
		if operation == "" || seen[operation] {
			return status.Error(codes.InvalidArgument, "budget policy operations must be valid and unique")
		}
		switch operation {
		case string(inference.OperationEmbeddings), string(inference.OperationChat), string(inference.OperationRerank), string(inference.OperationSummarize), string(inference.OperationClassify), string(inference.OperationImageAnalysis):
		default:
			return status.Error(codes.InvalidArgument, "budget policy operation is unsupported")
		}
		seen[operation] = true
	}
	limits := item.Limits
	if limits.MaximumRequests < 0 || limits.MaximumAttempts < 0 || limits.MaximumRetryAttempts < 0 || limits.MaximumConcurrentProviderCalls < 0 || limits.MaximumBatchItems < 0 || limits.MaximumInputTokensPerRequest < 0 || limits.MaximumOutputTokensPerRequest < 0 || limits.MaximumInputTokens < 0 || limits.MaximumOutputTokens < 0 || limits.MaximumProviderMillisPerRequest < 0 || limits.MaximumProviderMillis < 0 || limits.MaximumEstimatedCostMicros < 0 {
		return status.Error(codes.InvalidArgument, "budget limits cannot be negative")
	}
	if limits.BatchingMode != "SINGLE" && limits.BatchingMode != "BATCH" {
		return status.Error(codes.InvalidArgument, "budget batching mode is required")
	}
	if limits.BatchingMode == "BATCH" && limits.MaximumBatchItems == 0 {
		return status.Error(codes.InvalidArgument, "batch budgets require maximum_batch_items")
	}
	if limits.MaximumAttempts > 0 && limits.MaximumRetryAttempts > limits.MaximumAttempts {
		return status.Error(codes.InvalidArgument, "maximum retry attempts cannot exceed maximum attempts")
	}
	if limits.MaximumRequests > 0 && limits.MaximumAttempts > 0 && limits.MaximumAttempts < limits.MaximumRequests {
		return status.Error(codes.InvalidArgument, "maximum attempts cannot be lower than maximum requests")
	}
	if limits.MaximumEstimatedCostMicros > 0 && len(limits.Currency) != 3 {
		return status.Error(codes.InvalidArgument, "cost budgets require a three-letter currency")
	}
	item.ResolvedDependencies = nil
	if limits.PriceDefinitionVersionID != "" {
		if state == nil {
			return status.Error(codes.FailedPrecondition, "authoritative price-definition state is unavailable")
		}
		price, ok := state.CatalogVersions[limits.PriceDefinitionVersionID]
		if !ok || price.Kind != inference.CatalogResourcePriceDefinition || price.Scope != item.Scope || price.PriceDefinition == nil || price.Lifecycle != catalogmodel.LifecycleActive || price.Readiness != catalogmodel.ReadinessReady {
			return status.Error(codes.FailedPrecondition, "budget price definition version is unavailable")
		}
		if limits.Currency == "" || limits.Currency != price.PriceDefinition.Currency {
			return status.Error(codes.FailedPrecondition, "budget currency does not match the price definition version")
		}
		item.ResolvedDependencies = []catalogmodel.ResolvedDependency{{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_price_definition_version", ResourceID: price.ResourceID, VersionID: price.ID, SpaceID: price.Scope.SpaceID, DomainID: price.Scope.DomainID}, StructuralFingerprint: price.StructuralFingerprint, DependencyKind: "price_definition_version"}}
	}
	item.StructuralFingerprint = inferenceBudgetVersionFingerprint(*item)
	item.ETag = inferenceBudgetVersionETag(*item)
	return nil
}

func validateManagedParameterValue(name string, definition inference.ParameterDefinition, value catalogmodel.ParameterValue) error {
	validKind := map[string]catalogmodel.ParameterValueKind{"STRING": catalogmodel.ParameterString, "INTEGER": catalogmodel.ParameterInteger, "NUMBER": catalogmodel.ParameterNumber, "BOOLEAN": catalogmodel.ParameterBoolean, "STRING_LIST": catalogmodel.ParameterStringList}[definition.ValueType]
	if value.Kind != validKind {
		return status.Errorf(codes.InvalidArgument, "profile default parameter %q has the wrong value type", name)
	}
	switch value.Kind {
	case catalogmodel.ParameterInteger:
		number := float64(value.Integer)
		if (definition.MinimumNumber != 0 && number < definition.MinimumNumber) || (definition.MaximumNumber != 0 && number > definition.MaximumNumber) {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q is outside the allowed numeric range", name)
		}
	case catalogmodel.ParameterNumber:
		if math.IsNaN(value.Number) || math.IsInf(value.Number, 0) {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q must be finite", name)
		}
		if (definition.MinimumNumber != 0 && value.Number < definition.MinimumNumber) || (definition.MaximumNumber != 0 && value.Number > definition.MaximumNumber) {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q is outside the allowed numeric range", name)
		}
	case catalogmodel.ParameterString:
		if definition.MaximumLength > 0 && uint32(utf8.RuneCountInString(value.String)) > definition.MaximumLength {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q exceeds maximum length", name)
		}
	case catalogmodel.ParameterStringList:
		if definition.MaximumLength > 0 && uint32(len(value.StringList)) > definition.MaximumLength {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q exceeds maximum length", name)
		}
	}
	if len(definition.AllowedValues) > 0 {
		encoded := inferenceControlHash(value)
		matched := false
		for _, allowed := range definition.AllowedValues {
			if inferenceControlHash(allowed) == encoded {
				matched = true
				break
			}
		}
		if !matched {
			return status.Errorf(codes.InvalidArgument, "profile default parameter %q is not an allowed value", name)
		}
	}
	return nil
}

func validateManagedRoot(id string, scope inference.ResourceScope, key, displayName string) error {
	if _, err := uuid.Parse(id); err != nil {
		return status.Error(codes.InvalidArgument, "managed inference resource id must be a UUID")
	}
	if err := validateInferenceScope(scope); err != nil {
		return err
	}
	if strings.TrimSpace(key) == "" || strings.TrimSpace(displayName) == "" {
		return status.Error(codes.InvalidArgument, "managed inference resource key and display name are required")
	}
	return nil
}

func validateWorkloadModes(values []inference.WorkloadMode) error {
	seen := map[inference.WorkloadMode]bool{}
	for _, value := range values {
		switch value {
		case inference.WorkloadInteractive, inference.WorkloadAutomation, inference.WorkloadBackground, inference.WorkloadRetrieval, inference.WorkloadManagedGeneration:
		default:
			return status.Error(codes.InvalidArgument, "unsupported inference workload mode")
		}
		if seen[value] {
			return status.Error(codes.InvalidArgument, "inference workload modes must be unique")
		}
		seen[value] = true
	}
	return nil
}

func validateLifecycleTransition(current, target catalogmodel.Lifecycle) error {
	valid := (current == catalogmodel.LifecycleActive && target == catalogmodel.LifecycleDeprecated) || (current == catalogmodel.LifecycleDeprecated && target == catalogmodel.LifecycleActive) || ((current == catalogmodel.LifecycleActive || current == catalogmodel.LifecycleDeprecated) && target == catalogmodel.LifecycleRetired)
	if !valid {
		return status.Errorf(codes.FailedPrecondition, "invalid lifecycle transition %s -> %s", current, target)
	}
	return nil
}

func hasManagedUsage(values []catalogmodel.UsageReference, resourceType, resourceID, versionID string) bool {
	for _, value := range values {
		if value.Owner.ResourceType == resourceType && value.Owner.ResourceID == resourceID && value.Owner.VersionID == versionID {
			return true
		}
	}
	return false
}

func dedupeResolvedDependencies(values []catalogmodel.ResolvedDependency) []catalogmodel.ResolvedDependency {
	seen := map[string]bool{}
	out := make([]catalogmodel.ResolvedDependency, 0, len(values))
	for _, value := range values {
		key := schemaLikeDependencyKey(value.Identity)
		if !seen[key] {
			seen[key] = true
			out = append(out, value)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return schemaLikeDependencyKey(out[i].Identity) < schemaLikeDependencyKey(out[j].Identity)
	})
	return out
}

func schemaLikeDependencyKey(value catalogmodel.ResourceIdentity) string {
	return strings.Join([]string{value.ResourceType, value.SpaceID, value.DomainID, value.ResourceID, value.VersionID}, "\x00")
}

func deterministicControlID(namespace uuid.UUID, idempotencyKey, fallback string) string {
	seed := strings.TrimSpace(idempotencyKey)
	if seed == "" {
		seed = fallback + "\x00" + uuid.NewString()
	}
	return uuid.NewSHA1(namespace, []byte(seed)).String()
}

func cloneControlParameters(input map[string]catalogmodel.ParameterValue) map[string]catalogmodel.ParameterValue {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]catalogmodel.ParameterValue, len(input))
	for key, value := range input {
		value.StringList = append([]string(nil), value.StringList...)
		out[key] = value
	}
	return out
}

func cloneInferenceProfile(item inference.InferenceProfile) inference.InferenceProfile {
	item.Labels = cloneControlLabels(item.Labels)
	return item
}
func cloneInferenceProfileVersion(item inference.InferenceProfileVersion) inference.InferenceProfileVersion {
	return cloneJSON(item)
}
func cloneInferenceBudgetPolicy(item inference.InferenceBudgetPolicy) inference.InferenceBudgetPolicy {
	item.Labels = cloneControlLabels(item.Labels)
	return item
}
func cloneInferenceBudgetPolicyVersion(item inference.InferenceBudgetPolicyVersion) inference.InferenceBudgetPolicyVersion {
	return cloneJSON(item)
}

func cloneJSON[T any](item T) T {
	raw, _ := json.Marshal(item)
	var out T
	_ = json.Unmarshal(raw, &out)
	return out
}

func inferenceProfileETag(item inference.InferenceProfile) string {
	return inferenceControlHash(struct {
		ID, Active, Key, DisplayName, Description string
		Scope                                     inference.ResourceScope
		Labels                                    map[string]string
		Revision                                  uint64
		UpdateTime, Deleted                       time.Time
	}{item.ID, item.ActiveVersionID, item.Key, item.DisplayName, item.Description, item.Scope, item.Labels, item.UpdateRevision, item.UpdateTime, item.DeleteTime})
}
func inferenceProfileVersionFingerprint(item inference.InferenceProfileVersion) string {
	return inferenceControlHash(struct {
		ProfileID, Operation, TypeID, TypeFingerprint, ModelID, BudgetID string
		Modes                                                            []inference.WorkloadMode
		Pre                                                              inference.PreprocessingContract
		Output                                                           inference.OutputContract
		Privacy                                                          inference.PrivacyRequirementContract
		Route                                                            inference.RoutePolicyContract
		Definitions                                                      []inference.ParameterDefinition
		Defaults                                                         map[string]catalogmodel.ParameterValue
		Dependencies                                                     []catalogmodel.ResolvedDependency
	}{item.ProfileID, item.Operation, item.EmbeddingTypeID, item.EmbeddingTypeFingerprint, item.ModelVersionID, item.BudgetPolicyVersionID, item.UsageModes, item.Preprocessing, item.Output, item.PrivacyRequirement, item.RoutePolicy, item.ParameterDefinitions, item.DefaultParameters, item.ResolvedDependencies})
}
func inferenceProfileVersionETag(item inference.InferenceProfileVersion) string {
	return inferenceControlHash(struct {
		ID, Fingerprint string
		Lifecycle       catalogmodel.Lifecycle
		Readiness       catalogmodel.Readiness
		Revision        uint64
		UpdateTime      time.Time
	}{item.ID, item.StructuralFingerprint, item.Lifecycle, item.Readiness, item.UpdateRevision, item.UpdateTime})
}
func inferenceBudgetPolicyETag(item inference.InferenceBudgetPolicy) string {
	return inferenceControlHash(struct {
		ID, Active, Key, DisplayName, Description string
		Scope                                     inference.ResourceScope
		Labels                                    map[string]string
		Revision                                  uint64
		UpdateTime                                time.Time
	}{item.ID, item.ActiveVersionID, item.Key, item.DisplayName, item.Description, item.Scope, item.Labels, item.UpdateRevision, item.UpdateTime})
}
func inferenceBudgetVersionFingerprint(item inference.InferenceBudgetPolicyVersion) string {
	if len(item.ResolvedDependencies) == 0 {
		// Preserve fingerprints written by control-plane state versions 1 through 5.
		return inferenceControlHash(struct {
			PolicyID   string
			Operations []string
			Modes      []inference.WorkloadMode
			Limits     inference.BudgetLimitsContract
		}{item.PolicyID, item.Operations, item.UsageModes, item.Limits})
	}
	return inferenceControlHash(struct {
		PolicyID     string
		Operations   []string
		Modes        []inference.WorkloadMode
		Limits       inference.BudgetLimitsContract
		Dependencies []catalogmodel.ResolvedDependency
	}{item.PolicyID, item.Operations, item.UsageModes, item.Limits, item.ResolvedDependencies})
}
func inferenceBudgetVersionETag(item inference.InferenceBudgetPolicyVersion) string {
	return inferenceControlHash(struct {
		ID, Fingerprint string
		Lifecycle       catalogmodel.Lifecycle
		Readiness       catalogmodel.Readiness
		Revision        uint64
		UpdateTime      time.Time
	}{item.ID, item.StructuralFingerprint, item.Lifecycle, item.Readiness, item.UpdateRevision, item.UpdateTime})
}

func validateManagedInferenceState(state inferenceControlState) error {
	for id, item := range state.Profiles {
		if id != item.ID || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.ETag != inferenceProfileETag(item) {
			return fmt.Errorf("inference profile %s has invalid identity, revisions or etag", id)
		}
		if err := validateManagedRoot(item.ID, item.Scope, item.Key, item.DisplayName); err != nil {
			return fmt.Errorf("inference profile %s is invalid: %w", id, err)
		}
		if !item.DeleteTime.IsZero() && item.ActiveVersionID != "" {
			return fmt.Errorf("deleted inference profile %s has an active version", id)
		}
		if item.ActiveVersionID != "" {
			version, ok := state.ProfileVersions[item.ActiveVersionID]
			if !ok || version.ProfileID != item.ID || version.Scope != item.Scope || (version.Lifecycle != catalogmodel.LifecycleActive && version.Lifecycle != catalogmodel.LifecycleDeprecated) || version.Readiness != catalogmodel.ReadinessReady {
				return fmt.Errorf("inference profile %s has invalid active version", id)
			}
		}
	}
	for id, item := range state.ProfileVersions {
		if id != item.ID || item.Version == 0 || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.ETag != inferenceProfileVersionETag(item) {
			return fmt.Errorf("inference profile version %s has invalid identity, version, revisions or etag", id)
		}
		if item.Readiness != catalogmodel.ReadinessReady || (item.Lifecycle != catalogmodel.LifecycleActive && item.Lifecycle != catalogmodel.LifecycleDeprecated && item.Lifecycle != catalogmodel.LifecycleRetired && item.Lifecycle != catalogmodel.LifecycleDeleted) {
			return fmt.Errorf("inference profile version %s has invalid lifecycle or readiness", id)
		}
		parent, ok := state.Profiles[item.ProfileID]
		if !ok || parent.Scope != item.Scope || item.StructuralFingerprint != inferenceProfileVersionFingerprint(item) {
			return fmt.Errorf("inference profile version %s has invalid parent, scope or fingerprint", id)
		}
		if item.Lifecycle != catalogmodel.LifecycleRetired && item.Lifecycle != catalogmodel.LifecycleDeleted {
			candidate := cloneInferenceProfileVersion(item)
			if err := prepareInferenceProfileVersion(&state, &candidate, false); err != nil {
				return fmt.Errorf("inference profile version %s has invalid dependencies: %w", id, err)
			}
			if candidate.StructuralFingerprint != item.StructuralFingerprint {
				return fmt.Errorf("inference profile version %s has stale resolved dependencies", id)
			}
		}
	}
	for id, item := range state.BudgetPolicies {
		if id != item.ID || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.ETag != inferenceBudgetPolicyETag(item) {
			return fmt.Errorf("inference budget policy %s has invalid identity, revisions or etag", id)
		}
		if err := validateManagedRoot(item.ID, item.Scope, item.Key, item.DisplayName); err != nil {
			return fmt.Errorf("inference budget policy %s is invalid: %w", id, err)
		}
		if item.ActiveVersionID != "" {
			version, ok := state.BudgetPolicyVersions[item.ActiveVersionID]
			if !ok || version.PolicyID != item.ID || version.Scope != item.Scope || version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
				return fmt.Errorf("inference budget policy %s has invalid active version", id)
			}
		}
	}
	for id, item := range state.BudgetPolicyVersions {
		if id != item.ID || item.Version == 0 || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > state.Revision || item.StructuralFingerprint != inferenceBudgetVersionFingerprint(item) || item.ETag != inferenceBudgetVersionETag(item) {
			return fmt.Errorf("inference budget policy version %s has invalid identity, version, revision, fingerprint or etag", id)
		}
		if item.Readiness != catalogmodel.ReadinessReady || item.Lifecycle != catalogmodel.LifecycleActive {
			return fmt.Errorf("inference budget policy version %s has invalid lifecycle or readiness", id)
		}
		parent, ok := state.BudgetPolicies[item.PolicyID]
		if !ok || parent.Scope != item.Scope {
			return fmt.Errorf("inference budget policy version %s has unknown or cross-scope parent", id)
		}
		candidate := cloneInferenceBudgetPolicyVersion(item)
		if err := prepareInferenceBudgetVersion(&state, &candidate); err != nil {
			return fmt.Errorf("inference budget policy version %s is invalid: %w", id, err)
		}
	}
	for claimID, tombstone := range state.ClaimTombstones {
		if claimID == "" || tombstone.UsageClaimID != claimID || (tombstone.State != catalogmodel.LocalClaimAbandoned && tombstone.State != catalogmodel.LocalClaimDeleted) {
			return fmt.Errorf("inference profile claim tombstone %s is invalid", claimID)
		}
	}
	return validateInferenceCredentialState(state)
}
