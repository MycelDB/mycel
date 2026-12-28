package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	"github.com/myceldb/mycel/internal/filestore"
	"github.com/myceldb/mycel/internal/fsperm"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	recordTypeInferenceControlPlane wal.RecordType = "inference.control-plane.v1"
	inferenceControlStateVersion                   = 6
)

var (
	inferenceCatalogResourceNamespace = uuid.MustParse("e07e50e4-f753-5dba-93ef-badf2b5ae84c")
	inferenceCatalogVersionNamespace  = uuid.MustParse("3d43414f-f9fb-50fc-a8c8-b9e217c4067a")
)

type inferenceControlState struct {
	Version                     uint32                                                `json:"version"`
	Revision                    uint64                                                `json:"revision"`
	Resources                   map[string]inference.InferenceCatalogResource         `json:"resources"`
	CatalogVersions             map[string]inference.InferenceCatalogVersion          `json:"catalog_versions"`
	Profiles                    map[string]inference.InferenceProfile                 `json:"profiles"`
	ProfileVersions             map[string]inference.InferenceProfileVersion          `json:"profile_versions"`
	BudgetPolicies              map[string]inference.InferenceBudgetPolicy            `json:"budget_policies"`
	BudgetPolicyVersions        map[string]inference.InferenceBudgetPolicyVersion     `json:"budget_policy_versions"`
	ClaimTombstones             map[string]catalogmodel.LocalClaimTombstone           `json:"claim_tombstones"`
	Usage                       []catalogmodel.UsageReference                         `json:"usage,omitempty"`
	Credentials                 map[string]inference.InferenceCredential              `json:"credentials"`
	CredentialSecretVersions    map[string]inference.InferenceCredentialSecretVersion `json:"credential_secret_versions"`
	AuthorizationRevision       uint64                                                `json:"authorization_revision"`
	AuthorizationRevisionToken  string                                                `json:"authorization_revision_token"`
	SpaceAuthorizationRevisions map[string]uint64                                     `json:"space_authorization_revisions"`
	SpaceAuthorizationTokens    map[string]string                                     `json:"space_authorization_tokens"`
	CredentialCommandResults    map[string]inference.InferenceCredential              `json:"credential_command_results"`
	CredentialGrants            map[string]inference.InferenceCredentialGrant         `json:"credential_grants"`
	AuthorizationPolicies       map[string]inference.InferenceAuthorizationPolicy     `json:"authorization_policies"`
	GrantCommandResults         map[string]inference.InferenceCredentialGrant         `json:"grant_command_results"`
	PolicyCommandResults        map[string]inference.InferenceAuthorizationPolicy     `json:"policy_command_results"`
	InferenceAttempts           map[string]inference.InferenceAttempt                 `json:"inference_attempts"`
	InferenceAttemptEvents      []inference.InferenceAttemptEvent                     `json:"inference_attempt_events,omitempty"`
	InferenceAttemptSequence    uint64                                                `json:"inference_attempt_sequence"`
	AppliedCommands             map[string]string                                     `json:"applied_commands"`
}

type inferenceControlMutationKind string

const (
	controlCreateResource             inferenceControlMutationKind = "create_catalog_resource"
	controlCreateVersion              inferenceControlMutationKind = "create_catalog_version"
	controlActivateVersion            inferenceControlMutationKind = "activate_catalog_version"
	controlRetireVersion              inferenceControlMutationKind = "retire_catalog_version"
	controlCreateProfile              inferenceControlMutationKind = "create_profile"
	controlCreateProfileVersion       inferenceControlMutationKind = "create_profile_version"
	controlActivateProfileVersion     inferenceControlMutationKind = "activate_profile_version"
	controlSetProfileVersionLifecycle inferenceControlMutationKind = "set_profile_version_lifecycle"
	controlDeleteProfile              inferenceControlMutationKind = "delete_profile"
	controlRecordClaimTombstone       inferenceControlMutationKind = "record_profile_claim_tombstone"
	controlCreateBudgetPolicy         inferenceControlMutationKind = "create_budget_policy"
	controlCreateBudgetVersion        inferenceControlMutationKind = "create_budget_policy_version"
	controlActivateBudgetVersion      inferenceControlMutationKind = "activate_budget_policy_version"
	controlCreateCredential           inferenceControlMutationKind = "create_credential"
	controlRotateCredential           inferenceControlMutationKind = "rotate_credential"
	controlSetCredentialStatus        inferenceControlMutationKind = "set_credential_status"
	controlDeleteCredential           inferenceControlMutationKind = "delete_credential"
	controlCreateCredentialGrant      inferenceControlMutationKind = "create_credential_grant"
	controlRevokeCredentialGrant      inferenceControlMutationKind = "revoke_credential_grant"
	controlCreateAuthorizationPolicy  inferenceControlMutationKind = "create_authorization_policy"
	controlExpireAuthorizationPolicy  inferenceControlMutationKind = "expire_authorization_policy"
	controlAdmitInferenceAttempt      inferenceControlMutationKind = "admit_inference_attempt"
	controlStartInferenceAttempt      inferenceControlMutationKind = "start_inference_attempt"
	controlCompleteInferenceAttempt   inferenceControlMutationKind = "complete_inference_attempt"
	controlReconcileInferenceAttempt  inferenceControlMutationKind = "reconcile_inference_attempt"
)

type inferenceControlMutation struct {
	Version                uint32                                      `json:"version"`
	Kind                   inferenceControlMutationKind                `json:"kind"`
	CommandID              string                                      `json:"command_id"`
	At                     time.Time                                   `json:"at"`
	Resource               *inference.InferenceCatalogResource         `json:"resource,omitempty"`
	CatalogVersion         *inference.InferenceCatalogVersion          `json:"catalog_version,omitempty"`
	VersionID              string                                      `json:"version_id,omitempty"`
	Scope                  inference.ResourceScope                     `json:"scope,omitempty"`
	ExpectedETag           string                                      `json:"expected_etag,omitempty"`
	Profile                *inference.InferenceProfile                 `json:"profile,omitempty"`
	ProfileVersion         *inference.InferenceProfileVersion          `json:"profile_version,omitempty"`
	BudgetPolicy           *inference.InferenceBudgetPolicy            `json:"budget_policy,omitempty"`
	BudgetPolicyVersion    *inference.InferenceBudgetPolicyVersion     `json:"budget_policy_version,omitempty"`
	TargetLifecycle        catalogmodel.Lifecycle                      `json:"target_lifecycle,omitempty"`
	ClaimTombstone         *catalogmodel.LocalClaimTombstone           `json:"claim_tombstone,omitempty"`
	Credential             *inference.InferenceCredential              `json:"credential,omitempty"`
	CredentialSecret       *inference.InferenceCredentialSecretVersion `json:"credential_secret,omitempty"`
	TargetCredentialStatus inference.ManagedCredentialStatus           `json:"target_credential_status,omitempty"`
	Reason                 string                                      `json:"reason,omitempty"`
	AuthorizationToken     string                                      `json:"authorization_token,omitempty"`
	CredentialGrant        *inference.InferenceCredentialGrant         `json:"credential_grant,omitempty"`
	AuthorizationPolicy    *inference.InferenceAuthorizationPolicy     `json:"authorization_policy,omitempty"`
	AttemptID              string                                      `json:"attempt_id,omitempty"`
	AttemptAdmission       *inferenceAttemptAdmission                  `json:"attempt_admission,omitempty"`
	AttemptCompletion      *inferenceAttemptCompletion                 `json:"attempt_completion,omitempty"`
	StartAuthorizationID   string                                      `json:"start_authorization_id,omitempty"`
}

type CreateInferenceCatalogResourceInput struct {
	ID             string
	Kind           inference.CatalogResourceKind
	Scope          inference.ResourceScope
	Key            string
	DisplayName    string
	Description    string
	Labels         map[string]string
	InitialVersion inference.InferenceCatalogVersion
	IdempotencyKey string
}

type CreateInferenceCatalogVersionInput struct {
	ID              string
	Kind            inference.CatalogResourceKind
	ResourceID      string
	Scope           inference.ResourceScope
	Endpoint        *inference.EndpointVersionContract
	Model           *inference.ModelVersionContract
	Capability      *inference.CapabilityVersionContract
	PriceDefinition *inference.PriceDefinitionVersionContract
	ExpectedETag    string
	IdempotencyKey  string
}

func newInferenceControlState() inferenceControlState {
	return inferenceControlState{Version: inferenceControlStateVersion, Resources: map[string]inference.InferenceCatalogResource{}, CatalogVersions: map[string]inference.InferenceCatalogVersion{}, Profiles: map[string]inference.InferenceProfile{}, ProfileVersions: map[string]inference.InferenceProfileVersion{}, BudgetPolicies: map[string]inference.InferenceBudgetPolicy{}, BudgetPolicyVersions: map[string]inference.InferenceBudgetPolicyVersion{}, ClaimTombstones: map[string]catalogmodel.LocalClaimTombstone{}, Credentials: map[string]inference.InferenceCredential{}, CredentialSecretVersions: map[string]inference.InferenceCredentialSecretVersion{}, SpaceAuthorizationRevisions: map[string]uint64{}, SpaceAuthorizationTokens: map[string]string{}, CredentialCommandResults: map[string]inference.InferenceCredential{}, CredentialGrants: map[string]inference.InferenceCredentialGrant{}, AuthorizationPolicies: map[string]inference.InferenceAuthorizationPolicy{}, GrantCommandResults: map[string]inference.InferenceCredentialGrant{}, PolicyCommandResults: map[string]inference.InferenceAuthorizationPolicy{}, InferenceAttempts: map[string]inference.InferenceAttempt{}, AppliedCommands: map[string]string{}}
}

func (m *Module) initInferenceControlPlane(ctx context.Context, dataDir string, enc *encryption.Service) error {
	path := filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json")
	loaded, err := loadInferenceControlState(ctx, path, enc)
	if err != nil {
		return err
	}
	m.controlMu.Lock()
	m.controlPath = path
	m.controlState = loaded
	m.controlMu.Unlock()
	return nil
}

func (m *Module) CreateInferenceCatalogResource(ctx context.Context, input CreateInferenceCatalogResourceInput) (inference.InferenceCatalogResource, inference.InferenceCatalogVersion, error) {
	now := time.Now().UTC()
	input.Key = strings.TrimSpace(input.Key)
	input.DisplayName = strings.TrimSpace(input.DisplayName)
	if input.ID == "" {
		seed := input.IdempotencyKey
		if strings.TrimSpace(seed) == "" {
			seed = uuid.NewString()
		}
		input.ID = uuid.NewSHA1(inferenceCatalogResourceNamespace, []byte(scopeKey(input.Scope)+"\x00"+string(input.Kind)+"\x00"+input.Key+"\x00"+seed)).String()
	}
	if input.InitialVersion.ID == "" {
		seed := input.IdempotencyKey
		if strings.TrimSpace(seed) == "" {
			seed = uuid.NewString()
		}
		input.InitialVersion.ID = uuid.NewSHA1(inferenceCatalogVersionNamespace, []byte(input.ID+"\x00"+seed)).String()
	}
	resource := inference.InferenceCatalogResource{ID: input.ID, Kind: input.Kind, Scope: input.Scope, Key: input.Key, DisplayName: input.DisplayName, Description: strings.TrimSpace(input.Description), ActiveVersionID: input.InitialVersion.ID, Labels: cloneControlLabels(input.Labels), CreateTime: now, UpdateTime: now}
	resource.ETag = inferenceCatalogResourceETag(resource)
	version := input.InitialVersion
	version.ResourceID = resource.ID
	version.Kind = resource.Kind
	version.Scope = resource.Scope
	version.Version = 1
	version.Lifecycle = catalogmodel.LifecycleActive
	version.Readiness = catalogmodel.ReadinessReady
	version.CreateTime = now
	version.UpdateTime = now
	if err := validateInferenceCatalogResource(resource); err != nil {
		return inference.InferenceCatalogResource{}, inference.InferenceCatalogVersion{}, err
	}
	if err := m.prepareInferenceCatalogVersion(ctx, &version); err != nil {
		return inference.InferenceCatalogResource{}, inference.InferenceCatalogVersion{}, err
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCreateResource, CommandID: inferenceControlCommandID(controlCreateResource, input.IdempotencyKey), At: now, Resource: &resource, CatalogVersion: &version}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCatalogResource{}, inference.InferenceCatalogVersion{}, err
	}
	storedResource, err := m.GetInferenceCatalogResource(ctx, resource.Scope, resource.Kind, resource.ID)
	if err != nil {
		return inference.InferenceCatalogResource{}, inference.InferenceCatalogVersion{}, err
	}
	storedVersion, err := m.GetInferenceCatalogVersion(ctx, version.Scope, version.ID)
	return storedResource, storedVersion, err
}

func (m *Module) CreateInferenceCatalogVersion(ctx context.Context, input CreateInferenceCatalogVersionInput) (inference.InferenceCatalogVersion, error) {
	if input.ID == "" {
		seed := input.IdempotencyKey
		if strings.TrimSpace(seed) == "" {
			seed = uuid.NewString()
		}
		input.ID = uuid.NewSHA1(inferenceCatalogVersionNamespace, []byte(input.ResourceID+"\x00"+seed)).String()
	}
	version := inference.InferenceCatalogVersion{ID: input.ID, Kind: input.Kind, ResourceID: input.ResourceID, Scope: input.Scope, Endpoint: input.Endpoint, Model: input.Model, Capability: input.Capability, PriceDefinition: input.PriceDefinition, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady, CreateTime: time.Now().UTC(), UpdateTime: time.Now().UTC()}
	if err := m.prepareInferenceCatalogVersion(ctx, &version); err != nil {
		return inference.InferenceCatalogVersion{}, err
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCreateVersion, CommandID: inferenceControlCommandID(controlCreateVersion, input.IdempotencyKey), At: version.CreateTime, CatalogVersion: &version, ExpectedETag: strings.TrimSpace(input.ExpectedETag)}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCatalogVersion{}, err
	}
	return m.GetInferenceCatalogVersion(ctx, input.Scope, input.ID)
}

func (m *Module) GetInferenceCatalogResource(ctx context.Context, scope inference.ResourceScope, kind inference.CatalogResourceKind, id string) (inference.InferenceCatalogResource, error) {
	var forwarded inference.InferenceCatalogResource
	if ok, err := m.forwardControlPlaneRead(ctx, "get_catalog_resource", struct {
		Scope inference.ResourceScope       `json:"scope"`
		Kind  inference.CatalogResourceKind `json:"kind"`
		ID    string                        `json:"id"`
	}{scope, kind, id}, &forwarded); err != nil {
		return inference.InferenceCatalogResource{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceCatalogResource{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.Resources[strings.TrimSpace(id)]
	if !ok || item.Kind != kind || item.Scope != scope {
		return inference.InferenceCatalogResource{}, status.Error(codes.NotFound, "inference catalog resource not found")
	}
	return cloneInferenceCatalogResource(item), nil
}

func (m *Module) ListInferenceCatalogResources(ctx context.Context, scope inference.ResourceScope, kind inference.CatalogResourceKind) ([]inference.InferenceCatalogResource, error) {
	var forwarded []inference.InferenceCatalogResource
	if ok, err := m.forwardControlPlaneRead(ctx, "list_catalog_resources", struct {
		Scope inference.ResourceScope       `json:"scope"`
		Kind  inference.CatalogResourceKind `json:"kind"`
	}{scope, kind}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceCatalogResource, 0)
	for _, item := range m.controlState.Resources {
		if item.Kind == kind && item.Scope == scope {
			items = append(items, cloneInferenceCatalogResource(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	return items, nil
}

func (m *Module) GetInferenceCatalogVersion(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceCatalogVersion, error) {
	var forwarded inference.InferenceCatalogVersion
	if ok, err := m.forwardControlPlaneRead(ctx, "get_catalog_version", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceCatalogVersion{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceCatalogVersion{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.CatalogVersions[strings.TrimSpace(id)]
	if !ok || item.Scope != scope {
		return inference.InferenceCatalogVersion{}, status.Error(codes.NotFound, "inference catalog version not found")
	}
	return cloneInferenceCatalogVersion(item), nil
}

func (m *Module) ListInferenceCatalogVersions(ctx context.Context, scope inference.ResourceScope, kind inference.CatalogResourceKind, resourceID string) ([]inference.InferenceCatalogVersion, error) {
	var forwarded []inference.InferenceCatalogVersion
	if ok, err := m.forwardControlPlaneRead(ctx, "list_catalog_versions", struct {
		Scope      inference.ResourceScope       `json:"scope"`
		Kind       inference.CatalogResourceKind `json:"kind"`
		ResourceID string                        `json:"resource_id"`
	}{scope, kind, resourceID}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceCatalogVersion, 0)
	for _, item := range m.controlState.CatalogVersions {
		if item.Scope == scope && item.Kind == kind && item.ResourceID == resourceID {
			items = append(items, cloneInferenceCatalogVersion(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Version < items[j].Version })
	return items, nil
}

func (m *Module) ActivateInferenceCatalogVersion(ctx context.Context, scope inference.ResourceScope, versionID, expectedETag, idempotencyKey string) (inference.InferenceCatalogVersion, error) {
	mutation := inferenceControlMutation{Version: 1, Kind: controlActivateVersion, CommandID: inferenceControlCommandID(controlActivateVersion, idempotencyKey), At: time.Now().UTC(), VersionID: strings.TrimSpace(versionID), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag)}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCatalogVersion{}, err
	}
	return m.GetInferenceCatalogVersion(ctx, scope, versionID)
}

func (m *Module) RetireInferenceCatalogVersion(ctx context.Context, scope inference.ResourceScope, versionID, expectedETag, idempotencyKey string) (inference.InferenceCatalogVersion, error) {
	mutation := inferenceControlMutation{Version: 1, Kind: controlRetireVersion, CommandID: inferenceControlCommandID(controlRetireVersion, idempotencyKey), At: time.Now().UTC(), VersionID: strings.TrimSpace(versionID), Scope: scope, ExpectedETag: strings.TrimSpace(expectedETag)}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceCatalogVersion{}, err
	}
	return m.GetInferenceCatalogVersion(ctx, scope, versionID)
}

func (m *Module) InferenceControlPlaneRevision(ctx context.Context) (uint64, error) {
	var forwarded uint64
	if ok, err := m.forwardControlPlaneRead(ctx, "control_plane_revision", struct{}{}, &forwarded); err != nil {
		return 0, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return 0, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	return m.controlState.Revision, nil
}

func (m *Module) EnsureLinearizableControlPlaneRead(ctx context.Context) error {
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups == nil {
		return nil
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 {
		return status.Error(codes.Unavailable, "inference control-plane system group is unavailable")
	}
	if _, err := group.LinearizableRead(ctx); err != nil {
		return status.Error(codes.Unavailable, "inference control-plane linearizable read is unavailable")
	}
	return nil
}

func (m *Module) prepareInferenceCatalogVersion(ctx context.Context, item *inference.InferenceCatalogVersion) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "inference catalog version is required")
	}
	if item.PriceDefinition != nil {
		item.PriceDefinition.Currency = strings.ToUpper(strings.TrimSpace(item.PriceDefinition.Currency))
		for index := range item.PriceDefinition.CapabilityVersionIDs {
			item.PriceDefinition.CapabilityVersionIDs[index] = strings.TrimSpace(item.PriceDefinition.CapabilityVersionIDs[index])
		}
		sort.Strings(item.PriceDefinition.CapabilityVersionIDs)
	}
	if err := validateInferenceCatalogVersionShape(*item); err != nil {
		return err
	}
	if item.Model != nil && item.Model.Kind == string(inference.ModelKindEmbedding) {
		item.ResolvedDependencies = append(item.ResolvedDependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: item.Model.EmbeddingTypeID}, StructuralFingerprint: item.Model.EmbeddingTypeFingerprint, DependencyKind: "embedding_type"})
	}
	if item.Capability != nil {
		endpoint, err := m.GetInferenceCatalogVersion(ctx, item.Scope, item.Capability.EndpointVersionID)
		if err != nil || endpoint.Kind != inference.CatalogResourceEndpoint || endpoint.Lifecycle != catalogmodel.LifecycleActive || endpoint.Readiness != catalogmodel.ReadinessReady {
			return status.Error(codes.FailedPrecondition, "capability endpoint version is unavailable")
		}
		model, err := m.GetInferenceCatalogVersion(ctx, item.Scope, item.Capability.ModelVersionID)
		if err != nil || model.Kind != inference.CatalogResourceModel || model.Lifecycle != catalogmodel.LifecycleActive || model.Readiness != catalogmodel.ReadinessReady {
			return status.Error(codes.FailedPrecondition, "capability model version is unavailable")
		}
		if err := validateCapabilityModelCompatibility(*item.Capability, model); err != nil {
			return err
		}
		item.ResolvedDependencies = []catalogmodel.ResolvedDependency{
			{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_endpoint_version", ResourceID: endpoint.ResourceID, VersionID: endpoint.ID, SpaceID: endpoint.Scope.SpaceID, DomainID: endpoint.Scope.DomainID}, StructuralFingerprint: endpoint.StructuralFingerprint, DependencyKind: "endpoint_version"},
			{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_model_version", ResourceID: model.ResourceID, VersionID: model.ID, SpaceID: model.Scope.SpaceID, DomainID: model.Scope.DomainID}, StructuralFingerprint: model.StructuralFingerprint, DependencyKind: "model_version"},
		}
	}
	if item.PriceDefinition != nil {
		item.ResolvedDependencies = item.ResolvedDependencies[:0]
		for _, capabilityID := range item.PriceDefinition.CapabilityVersionIDs {
			capability, err := m.GetInferenceCatalogVersion(ctx, item.Scope, capabilityID)
			if err != nil || capability.Kind != inference.CatalogResourceCapability || capability.Lifecycle != catalogmodel.LifecycleActive || capability.Readiness != catalogmodel.ReadinessReady {
				return status.Error(codes.FailedPrecondition, "price definition capability version is unavailable")
			}
			item.ResolvedDependencies = append(item.ResolvedDependencies, catalogmodel.ResolvedDependency{Identity: catalogmodel.ResourceIdentity{ResourceType: "inference_capability_version", ResourceID: capability.ResourceID, VersionID: capability.ID, SpaceID: capability.Scope.SpaceID, DomainID: capability.Scope.DomainID}, StructuralFingerprint: capability.StructuralFingerprint, DependencyKind: "priced_capability_version"})
		}
	}
	item.StructuralFingerprint = inferenceCatalogVersionFingerprint(*item)
	item.ETag = inferenceCatalogVersionETag(*item)
	return nil
}

func (m *Module) submitInferenceControlMutation(ctx context.Context, mutation inferenceControlMutation) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(mutation.CommandID) == "" {
		mutation.CommandID = string(mutation.Kind) + ":" + uuid.NewString()
	}
	payload, err := json.Marshal(mutation)
	if err != nil {
		return err
	}
	m.mu.Lock()
	groups := m.raftGroups
	writeAllowed := m.writeAllowed
	m.mu.Unlock()
	if groups != nil {
		group, ok := groups.Group(consensus.SystemGroupID)
		if !ok || group == nil || group.Leader() == 0 {
			return status.Error(codes.Unavailable, "inference control-plane system group is unavailable")
		}
		cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceControlPlane, payload, mutation.CommandID)
		_, err := group.Propose(ctx, cmd)
		return err
	}
	if writeAllowed != nil {
		if err := writeAllowed(); err != nil {
			return err
		}
	}
	return m.applyInferenceControlMutation(ctx, mutation)
}

func (m *Module) applyInferenceControlRecord(ctx context.Context, record wal.Record) error {
	var mutation inferenceControlMutation
	if err := json.Unmarshal(record.Payload, &mutation); err != nil {
		return fmt.Errorf("decode inference control-plane mutation: %w", err)
	}
	return m.applyInferenceControlMutation(ctx, mutation)
}

func (m *Module) applyInferenceControlMutation(ctx context.Context, mutation inferenceControlMutation) error {
	m.controlApplyMu.Lock()
	defer m.controlApplyMu.Unlock()
	if mutation.Version != 1 || mutation.At.IsZero() || strings.TrimSpace(mutation.CommandID) == "" {
		return status.Error(codes.FailedPrecondition, "invalid inference control-plane mutation envelope")
	}
	m.controlMu.RLock()
	current, err := cloneInferenceControlState(m.controlState)
	m.controlMu.RUnlock()
	if err != nil {
		return err
	}
	digest := inferenceControlDigest(mutation)
	if existing, ok := current.AppliedCommands[mutation.CommandID]; ok {
		if existing != digest {
			return status.Error(codes.AlreadyExists, "inference control-plane idempotency key was reused with different input")
		}
		return nil
	}
	nextRevision := current.Revision + 1
	if err := applyInferenceControlMutationToState(&current, mutation, nextRevision); err != nil {
		return err
	}
	current.Revision = nextRevision
	current.AppliedCommands[mutation.CommandID] = digest
	if err := m.persistInferenceControlState(ctx, current); err != nil {
		return err
	}
	m.controlMu.Lock()
	m.controlState = current
	m.controlMu.Unlock()
	return nil
}

func applyInferenceControlMutationToState(state *inferenceControlState, mutation inferenceControlMutation, nextRevision uint64) error {
	switch mutation.Kind {
	case controlCreateResource:
		if mutation.Resource == nil || mutation.CatalogVersion == nil {
			return status.Error(codes.InvalidArgument, "catalog resource and initial version are required")
		}
		resource := cloneInferenceCatalogResource(*mutation.Resource)
		version := cloneInferenceCatalogVersion(*mutation.CatalogVersion)
		if _, ok := state.Resources[resource.ID]; ok {
			return status.Error(codes.AlreadyExists, "inference catalog resource already exists")
		}
		for _, existing := range state.Resources {
			if existing.Kind == resource.Kind && existing.Scope == resource.Scope && strings.EqualFold(existing.Key, resource.Key) {
				return status.Error(codes.AlreadyExists, "inference catalog resource key already exists")
			}
		}
		if _, ok := state.CatalogVersions[version.ID]; ok {
			return status.Error(codes.AlreadyExists, "inference catalog version already exists")
		}
		if err := validateInferenceControlDependencies(state, version); err != nil {
			return err
		}
		resource.CreateRevision = nextRevision
		resource.UpdateRevision = nextRevision
		version.CreateRevision = nextRevision
		version.UpdateRevision = nextRevision
		resource.ETag = inferenceCatalogResourceETag(resource)
		version.ETag = inferenceCatalogVersionETag(version)
		state.Resources[resource.ID] = resource
		state.CatalogVersions[version.ID] = version
	case controlCreateVersion:
		if mutation.CatalogVersion == nil {
			return status.Error(codes.InvalidArgument, "inference catalog version is required")
		}
		version := cloneInferenceCatalogVersion(*mutation.CatalogVersion)
		resource, ok := state.Resources[version.ResourceID]
		if !ok || resource.Kind != version.Kind || resource.Scope != version.Scope {
			return status.Error(codes.NotFound, "inference catalog resource not found")
		}
		if mutation.ExpectedETag != "" && resource.ETag != mutation.ExpectedETag {
			return status.Error(codes.Aborted, "inference catalog resource etag precondition changed")
		}
		if _, ok := state.CatalogVersions[version.ID]; ok {
			return status.Error(codes.AlreadyExists, "inference catalog version already exists")
		}
		if err := validateInferenceControlDependencies(state, version); err != nil {
			return err
		}
		var maximum uint64
		for _, existing := range state.CatalogVersions {
			if existing.ResourceID == resource.ID && existing.Version > maximum {
				maximum = existing.Version
			}
		}
		version.Version = maximum + 1
		version.CreateRevision = nextRevision
		version.UpdateRevision = nextRevision
		version.ETag = inferenceCatalogVersionETag(version)
		state.CatalogVersions[version.ID] = version
	case controlActivateVersion:
		version, ok := state.CatalogVersions[mutation.VersionID]
		if !ok || version.Scope != mutation.Scope {
			return status.Error(codes.NotFound, "inference catalog version not found")
		}
		if mutation.ExpectedETag != "" && version.ETag != mutation.ExpectedETag {
			return status.Error(codes.Aborted, "inference catalog version etag precondition changed")
		}
		if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
			return status.Error(codes.FailedPrecondition, "only ready active catalog versions may be activated")
		}
		if err := validateInferenceControlDependencies(state, version); err != nil {
			return err
		}
		if version.Kind == inference.CatalogResourceEndpoint && version.Endpoint != nil {
			for _, credential := range state.Credentials {
				if credential.EndpointID == version.ResourceID && credential.DeleteTime.IsZero() && credential.Status != inference.ManagedCredentialRevoked && !endpointSupportsCredentialAuth(version.Endpoint.CredentialAuthTypes, credential.AuthType) {
					return status.Error(codes.FailedPrecondition, "endpoint version is incompatible with an existing inference credential")
				}
			}
		}
		resource := state.Resources[version.ResourceID]
		resource.ActiveVersionID = version.ID
		resource.UpdateTime = mutation.At
		resource.UpdateRevision = nextRevision
		resource.ETag = inferenceCatalogResourceETag(resource)
		state.Resources[resource.ID] = resource
	case controlRetireVersion:
		version, ok := state.CatalogVersions[mutation.VersionID]
		if !ok || version.Scope != mutation.Scope {
			return status.Error(codes.NotFound, "inference catalog version not found")
		}
		if mutation.ExpectedETag != "" && version.ETag != mutation.ExpectedETag {
			return status.Error(codes.Aborted, "inference catalog version etag precondition changed")
		}
		resource := state.Resources[version.ResourceID]
		if version.Lifecycle != catalogmodel.LifecycleActive && version.Lifecycle != catalogmodel.LifecycleDeprecated {
			return status.Error(codes.FailedPrecondition, "inference catalog version cannot transition to retired")
		}
		for _, dependent := range state.CatalogVersions {
			if dependent.Lifecycle == catalogmodel.LifecycleRetired || dependent.Lifecycle == catalogmodel.LifecycleDeleted {
				continue
			}
			for _, dependency := range dependent.ResolvedDependencies {
				if dependency.Identity.VersionID == version.ID {
					return status.Error(codes.FailedPrecondition, "inference catalog version is still referenced")
				}
			}
		}
		for _, dependent := range state.ProfileVersions {
			if dependent.Lifecycle == catalogmodel.LifecycleRetired || dependent.Lifecycle == catalogmodel.LifecycleDeleted {
				continue
			}
			for _, dependency := range dependent.ResolvedDependencies {
				if dependency.Identity.VersionID == version.ID {
					return status.Error(codes.FailedPrecondition, "inference catalog version is still referenced by an inference profile")
				}
			}
		}
		for _, dependent := range state.BudgetPolicyVersions {
			if dependent.Lifecycle == catalogmodel.LifecycleRetired || dependent.Lifecycle == catalogmodel.LifecycleDeleted {
				continue
			}
			for _, dependency := range dependent.ResolvedDependencies {
				if dependency.Identity.VersionID == version.ID {
					return status.Error(codes.FailedPrecondition, "inference catalog version is still referenced by an inference budget policy")
				}
			}
		}
		if inferenceAuthorizationReferencesVersion(*state, version.ID) {
			return status.Error(codes.FailedPrecondition, "inference catalog version is still referenced by inference authorization")
		}
		version.Lifecycle = catalogmodel.LifecycleRetired
		version.UpdateTime = mutation.At
		version.UpdateRevision = nextRevision
		version.ETag = inferenceCatalogVersionETag(version)
		state.CatalogVersions[version.ID] = version
		if resource.ActiveVersionID == version.ID {
			resource.ActiveVersionID = ""
			resource.UpdateTime = mutation.At
			resource.UpdateRevision = nextRevision
			resource.ETag = inferenceCatalogResourceETag(resource)
			state.Resources[resource.ID] = resource
		}
	default:
		handled, err := applyManagedInferenceControlMutation(state, mutation, nextRevision)
		if handled {
			return err
		}
		return status.Errorf(codes.FailedPrecondition, "unsupported inference control-plane mutation %q", mutation.Kind)
	}
	return nil
}

func validateCapabilityModelCompatibility(capability inference.CapabilityVersionContract, model inference.InferenceCatalogVersion) error {
	if model.Model == nil {
		return status.Error(codes.FailedPrecondition, "capability model contract is unavailable")
	}
	expectedKind := inference.ModelKindGenerative
	switch capability.Operation {
	case string(inference.OperationEmbeddings):
		expectedKind = inference.ModelKindEmbedding
	case string(inference.OperationRerank):
		expectedKind = inference.ModelKindReranker
	}
	if model.Model.Kind != string(expectedKind) {
		return status.Error(codes.FailedPrecondition, "capability operation is incompatible with the model kind")
	}
	if capability.MaximumOutputTokens > 0 && model.Model.MaximumOutputTokens > 0 && capability.MaximumOutputTokens > model.Model.MaximumOutputTokens {
		return status.Error(codes.FailedPrecondition, "capability maximum output tokens exceed the model contract")
	}
	if capability.MaximumInputTokens > 0 && model.Model.ContextTokens > 0 && capability.MaximumInputTokens > model.Model.ContextTokens {
		return status.Error(codes.FailedPrecondition, "capability maximum input tokens exceed the model context contract")
	}
	return nil
}

func validateInferenceControlDependencies(state *inferenceControlState, item inference.InferenceCatalogVersion) error {
	if item.PriceDefinition != nil {
		fingerprints := map[string]string{}
		for _, dependency := range item.ResolvedDependencies {
			fingerprints[dependency.Identity.VersionID] = dependency.StructuralFingerprint
		}
		for _, capabilityID := range item.PriceDefinition.CapabilityVersionIDs {
			capability, ok := state.CatalogVersions[capabilityID]
			if !ok || capability.Kind != inference.CatalogResourceCapability || capability.Scope != item.Scope || capability.Lifecycle != catalogmodel.LifecycleActive || capability.Readiness != catalogmodel.ReadinessReady || fingerprints[capability.ID] != capability.StructuralFingerprint {
				return status.Error(codes.FailedPrecondition, "price definition capability dependency changed")
			}
		}
		return nil
	}
	if item.Capability == nil {
		return nil
	}
	endpoint, ok := state.CatalogVersions[item.Capability.EndpointVersionID]
	if !ok || endpoint.Kind != inference.CatalogResourceEndpoint || endpoint.Scope != item.Scope || endpoint.Lifecycle != catalogmodel.LifecycleActive || endpoint.Readiness != catalogmodel.ReadinessReady {
		return status.Error(codes.FailedPrecondition, "capability endpoint version is unavailable")
	}
	model, ok := state.CatalogVersions[item.Capability.ModelVersionID]
	if !ok || model.Kind != inference.CatalogResourceModel || model.Scope != item.Scope || model.Lifecycle != catalogmodel.LifecycleActive || model.Readiness != catalogmodel.ReadinessReady {
		return status.Error(codes.FailedPrecondition, "capability model version is unavailable")
	}
	fingerprints := map[string]string{}
	for _, dependency := range item.ResolvedDependencies {
		fingerprints[dependency.Identity.VersionID] = dependency.StructuralFingerprint
	}
	if fingerprints[endpoint.ID] != endpoint.StructuralFingerprint || fingerprints[model.ID] != model.StructuralFingerprint {
		return status.Error(codes.FailedPrecondition, "capability dependency fingerprints changed")
	}
	return validateCapabilityModelCompatibility(*item.Capability, model)
}

func validateInferenceCatalogResource(item inference.InferenceCatalogResource) error {
	if _, err := uuid.Parse(item.ID); err != nil {
		return status.Error(codes.InvalidArgument, "inference catalog resource id must be a UUID")
	}
	if err := validateInferenceScope(item.Scope); err != nil {
		return err
	}
	switch item.Kind {
	case inference.CatalogResourceEndpoint, inference.CatalogResourceModel, inference.CatalogResourceCapability, inference.CatalogResourcePriceDefinition:
	default:
		return status.Error(codes.InvalidArgument, "inference catalog resource kind is required")
	}
	if strings.TrimSpace(item.Key) == "" || strings.TrimSpace(item.DisplayName) == "" {
		return status.Error(codes.InvalidArgument, "inference catalog key and display name are required")
	}
	return nil
}

func validateInferenceCatalogVersionShape(item inference.InferenceCatalogVersion) error {
	if _, err := uuid.Parse(item.ID); err != nil {
		return status.Error(codes.InvalidArgument, "inference catalog version id must be a UUID")
	}
	if _, err := uuid.Parse(item.ResourceID); err != nil {
		return status.Error(codes.InvalidArgument, "inference catalog resource id must be a UUID")
	}
	if err := validateInferenceScope(item.Scope); err != nil {
		return err
	}
	contracts := 0
	if item.Endpoint != nil {
		contracts++
	}
	if item.Model != nil {
		contracts++
	}
	if item.Capability != nil {
		contracts++
	}
	if item.PriceDefinition != nil {
		contracts++
	}
	if contracts != 1 {
		return status.Error(codes.InvalidArgument, "exactly one inference catalog version contract is required")
	}
	switch item.Kind {
	case inference.CatalogResourceEndpoint:
		if item.Endpoint == nil || strings.TrimSpace(item.Endpoint.ConnectorType) == "" || strings.TrimSpace(item.Endpoint.EndpointURL) == "" || strings.TrimSpace(item.Endpoint.NetworkClass) == "" || strings.TrimSpace(item.Endpoint.PrivacyClass) == "" {
			return status.Error(codes.InvalidArgument, "endpoint connector, URL, network class and privacy class are required")
		}
		parsed, err := url.Parse(item.Endpoint.EndpointURL)
		if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
			return status.Error(codes.InvalidArgument, "endpoint_url must be an absolute URL without user information, query parameters or fragments")
		}
		definitions, err := validateInferenceParameterDefinitions(item.Endpoint.ParameterDefinitions)
		if err != nil {
			return err
		}
		switch item.Endpoint.NetworkClass {
		case "LOCAL", "PRIVATE_NETWORK", "PUBLIC_INTERNET":
		default:
			return status.Error(codes.InvalidArgument, "unsupported endpoint network class")
		}
		switch item.Endpoint.PrivacyClass {
		case "LOCAL_ONLY", "PRIVATE", "THIRD_PARTY":
		default:
			return status.Error(codes.InvalidArgument, "unsupported endpoint privacy class")
		}
		authTypes := map[string]bool{}
		for _, authType := range item.Endpoint.CredentialAuthTypes {
			switch authType {
			case "NONE", "API_KEY", "BEARER", "BASIC":
			default:
				return status.Errorf(codes.InvalidArgument, "unsupported endpoint credential auth type %q", authType)
			}
			if authTypes[authType] {
				return status.Errorf(codes.InvalidArgument, "duplicate endpoint credential auth type %q", authType)
			}
			authTypes[authType] = true
		}
		for name := range item.Endpoint.ResolvedParameters {
			definition, ok := definitions[name]
			if !ok {
				return status.Errorf(codes.InvalidArgument, "resolved endpoint parameter %q has no definition", name)
			}
			if definition.Sensitive {
				return status.Error(codes.InvalidArgument, "sensitive endpoint parameters cannot be persisted in resolved_parameters")
			}
		}
	case inference.CatalogResourceModel:
		if item.Model == nil || strings.TrimSpace(item.Model.Kind) == "" || strings.TrimSpace(item.Model.ProviderModelName) == "" {
			return status.Error(codes.InvalidArgument, "model kind and provider model name are required")
		}
		switch item.Model.Kind {
		case string(inference.ModelKindGenerative), string(inference.ModelKindEmbedding), string(inference.ModelKindReranker):
		default:
			return status.Error(codes.InvalidArgument, "unsupported inference model kind")
		}
		if item.Model.Kind == string(inference.ModelKindEmbedding) {
			if item.Model.EmbeddingTypeID == "" || item.Model.EmbeddingTypeFingerprint == "" || item.Model.Output.EmbeddingTypeID != item.Model.EmbeddingTypeID || item.Model.Output.EmbeddingTypeFingerprint != item.Model.EmbeddingTypeFingerprint {
				return status.Error(codes.FailedPrecondition, "embedding model output contract must exactly match its embedding type")
			}
		}
		if item.Model.Preprocessing.ContractID == "" || item.Model.Preprocessing.ContractVersion == 0 || item.Model.Preprocessing.StructuralFingerprint == "" || item.Model.Output.StructuralFingerprint == "" {
			return status.Error(codes.InvalidArgument, "model preprocessing and output structural contracts are required")
		}
	case inference.CatalogResourceCapability:
		if item.Capability == nil || item.Capability.EndpointVersionID == "" || item.Capability.ModelVersionID == "" || item.Capability.Operation == "" || item.Capability.BatchingMode == "" {
			return status.Error(codes.InvalidArgument, "capability endpoint, model, operation and batching mode are required")
		}
		switch item.Capability.Operation {
		case string(inference.OperationEmbeddings), string(inference.OperationChat), string(inference.OperationRerank), string(inference.OperationSummarize), string(inference.OperationClassify), string(inference.OperationImageAnalysis):
		default:
			return status.Error(codes.InvalidArgument, "unsupported inference capability operation")
		}
		switch item.Capability.BatchingMode {
		case "SINGLE":
			if item.Capability.MaximumBatchItems > 1 {
				return status.Error(codes.InvalidArgument, "single-item capability cannot declare maximum_batch_items greater than one")
			}
		case "BATCH":
			if item.Capability.MaximumBatchItems == 0 {
				return status.Error(codes.InvalidArgument, "batch capability requires maximum_batch_items")
			}
		default:
			return status.Error(codes.InvalidArgument, "unsupported inference batching mode")
		}
		definitions, err := validateInferenceParameterDefinitions(item.Capability.ParameterDefinitions)
		if err != nil {
			return err
		}
		for name := range item.Capability.DefaultParameters {
			definition, ok := definitions[name]
			if !ok {
				return status.Errorf(codes.InvalidArgument, "default capability parameter %q has no definition", name)
			}
			if definition.Sensitive {
				return status.Error(codes.InvalidArgument, "sensitive capability parameters cannot have persisted defaults")
			}
		}
	case inference.CatalogResourcePriceDefinition:
		if item.PriceDefinition == nil || len(item.PriceDefinition.Currency) != 3 || len(item.PriceDefinition.CapabilityVersionIDs) == 0 {
			return status.Error(codes.InvalidArgument, "price definition currency and capability versions are required")
		}
		if item.PriceDefinition.Currency != strings.ToUpper(strings.TrimSpace(item.PriceDefinition.Currency)) {
			return status.Error(codes.InvalidArgument, "price definition currency must be an uppercase three-letter code")
		}
		if item.PriceDefinition.FixedRequestMicros < 0 || item.PriceDefinition.BatchItemMicros < 0 || item.PriceDefinition.InputMicrosPerMillionTokens < 0 || item.PriceDefinition.OutputMicrosPerMillionTokens < 0 {
			return status.Error(codes.InvalidArgument, "price definition rates cannot be negative")
		}
		if item.PriceDefinition.FixedRequestMicros == 0 && item.PriceDefinition.BatchItemMicros == 0 && item.PriceDefinition.InputMicrosPerMillionTokens == 0 && item.PriceDefinition.OutputMicrosPerMillionTokens == 0 {
			return status.Error(codes.InvalidArgument, "price definition requires at least one non-zero rate")
		}
		seen := map[string]bool{}
		for _, capabilityID := range item.PriceDefinition.CapabilityVersionIDs {
			if _, err := uuid.Parse(capabilityID); err != nil || seen[capabilityID] {
				return status.Error(codes.InvalidArgument, "price definition capability versions must be unique UUIDs")
			}
			seen[capabilityID] = true
		}
	default:
		return status.Error(codes.InvalidArgument, "inference catalog resource kind is required")
	}
	return nil
}

func validateInferenceParameterDefinitions(values []inference.ParameterDefinition) (map[string]inference.ParameterDefinition, error) {
	definitions := make(map[string]inference.ParameterDefinition, len(values))
	for _, value := range values {
		name := strings.TrimSpace(value.Name)
		if name == "" || strings.TrimSpace(value.ValueType) == "" {
			return nil, status.Error(codes.InvalidArgument, "inference parameter definition name and value type are required")
		}
		if _, ok := definitions[name]; ok {
			return nil, status.Errorf(codes.InvalidArgument, "duplicate inference parameter definition %q", name)
		}
		switch value.ValueType {
		case "STRING", "INTEGER", "NUMBER", "BOOLEAN", "STRING_LIST":
		default:
			return nil, status.Errorf(codes.InvalidArgument, "unsupported inference parameter value type %q", value.ValueType)
		}
		if value.Sensitive && (value.DefaultValue != nil || len(value.AllowedValues) > 0) {
			return nil, status.Errorf(codes.InvalidArgument, "sensitive inference parameter %q cannot expose defaults or allowed values", name)
		}
		definitions[name] = value
	}
	return definitions, nil
}

func validateInferenceScope(scope inference.ResourceScope) error {
	if scope.DomainID != "" && scope.SpaceID == "" {
		return status.Error(codes.InvalidArgument, "domain-scoped inference resources require space_id")
	}
	if scope.SpaceID != "" {
		if _, err := uuid.Parse(scope.SpaceID); err != nil {
			return status.Error(codes.InvalidArgument, "inference resource scope space_id must be a UUID")
		}
	}
	if scope.DomainID != "" {
		if _, err := uuid.Parse(scope.DomainID); err != nil {
			return status.Error(codes.InvalidArgument, "inference resource scope domain_id must be a UUID")
		}
	}
	return nil
}

func (m *Module) persistInferenceControlState(ctx context.Context, state inferenceControlState) error {
	if err := validateInferenceControlState(state); err != nil {
		return err
	}
	if err := validateInferenceCredentialSecrets(ctx, state, m.encryption); err != nil {
		return err
	}
	if strings.TrimSpace(m.controlPath) == "" {
		return nil
	}
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if m.encryption != nil && m.encryption.Enabled() {
		raw, err = m.encryption.EncryptRecord(ctx, raw, []byte("inference-control-plane-state:v1"))
		if err != nil {
			return err
		}
	}
	return filestore.WriteFileAtomic(m.controlPath, raw, fsperm.PrivateFile)
}

func loadInferenceControlState(ctx context.Context, path string, enc *encryption.Service) (inferenceControlState, error) {
	state := newInferenceControlState()
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return state, nil
	}
	if err != nil {
		return inferenceControlState{}, err
	}
	if enc != nil && enc.Enabled() {
		raw, err = enc.DecryptRecord(ctx, raw, []byte("inference-control-plane-state:v1"))
		if err != nil {
			return inferenceControlState{}, err
		}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return inferenceControlState{}, errors.New("inference control-plane state file is empty")
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		return inferenceControlState{}, err
	}
	normalizeInferenceControlState(&state)
	if err := validateInferenceControlState(state); err != nil {
		return inferenceControlState{}, err
	}
	if err := validateInferenceCredentialSecrets(ctx, state, enc); err != nil {
		return inferenceControlState{}, err
	}
	return state, nil
}

func validateInferenceControlState(state inferenceControlState) error {
	if state.Version != inferenceControlStateVersion {
		return fmt.Errorf("unsupported inference control-plane state version %d", state.Version)
	}
	for id, resource := range state.Resources {
		if id != resource.ID {
			return fmt.Errorf("inference catalog resource key %q does not match identity", id)
		}
		if err := validateInferenceCatalogResource(resource); err != nil {
			return err
		}
		if resource.CreateRevision == 0 || resource.UpdateRevision < resource.CreateRevision || resource.UpdateRevision > state.Revision {
			return fmt.Errorf("inference catalog resource %s has invalid revisions", id)
		}
		if resource.ActiveVersionID != "" {
			version, ok := state.CatalogVersions[resource.ActiveVersionID]
			if !ok || version.ResourceID != resource.ID {
				return fmt.Errorf("inference catalog resource %s has invalid active version", id)
			}
		}
	}
	for id, version := range state.CatalogVersions {
		if id != version.ID {
			return fmt.Errorf("inference catalog version key %q does not match identity", id)
		}
		if err := validateInferenceCatalogVersionShape(version); err != nil {
			return err
		}
		if version.CreateRevision == 0 || version.UpdateRevision < version.CreateRevision || version.UpdateRevision > state.Revision {
			return fmt.Errorf("inference catalog version %s has invalid revisions", id)
		}
		resource, ok := state.Resources[version.ResourceID]
		if !ok || resource.Kind != version.Kind || resource.Scope != version.Scope {
			return fmt.Errorf("inference catalog version %s has invalid parent", id)
		}
		if version.StructuralFingerprint != inferenceCatalogVersionFingerprint(version) {
			return fmt.Errorf("inference catalog version %s structural fingerprint mismatch", id)
		}
		if version.Lifecycle != catalogmodel.LifecycleRetired && version.Lifecycle != catalogmodel.LifecycleDeleted {
			if err := validateInferenceControlDependencies(&state, version); err != nil {
				return fmt.Errorf("inference catalog version %s dependency validation: %w", id, err)
			}
		}
	}
	if err := validateManagedInferenceState(state); err != nil {
		return err
	}
	return nil
}

func normalizeInferenceControlState(state *inferenceControlState) {
	if state.Version == 1 || state.Version == 2 || state.Version == 3 || state.Version == 4 || state.Version == 5 {
		state.Version = inferenceControlStateVersion
	}
	if state.Resources == nil {
		state.Resources = map[string]inference.InferenceCatalogResource{}
	}
	if state.CatalogVersions == nil {
		state.CatalogVersions = map[string]inference.InferenceCatalogVersion{}
	}
	if state.Profiles == nil {
		state.Profiles = map[string]inference.InferenceProfile{}
	}
	if state.ProfileVersions == nil {
		state.ProfileVersions = map[string]inference.InferenceProfileVersion{}
	}
	if state.BudgetPolicies == nil {
		state.BudgetPolicies = map[string]inference.InferenceBudgetPolicy{}
	}
	if state.BudgetPolicyVersions == nil {
		state.BudgetPolicyVersions = map[string]inference.InferenceBudgetPolicyVersion{}
	}
	if state.ClaimTombstones == nil {
		state.ClaimTombstones = map[string]catalogmodel.LocalClaimTombstone{}
	}
	if state.Credentials == nil {
		state.Credentials = map[string]inference.InferenceCredential{}
	}
	if state.CredentialSecretVersions == nil {
		state.CredentialSecretVersions = map[string]inference.InferenceCredentialSecretVersion{}
	}
	if state.SpaceAuthorizationRevisions == nil {
		state.SpaceAuthorizationRevisions = map[string]uint64{}
	}
	if state.SpaceAuthorizationTokens == nil {
		state.SpaceAuthorizationTokens = map[string]string{}
	}
	if state.CredentialCommandResults == nil {
		state.CredentialCommandResults = map[string]inference.InferenceCredential{}
	}
	if state.CredentialGrants == nil {
		state.CredentialGrants = map[string]inference.InferenceCredentialGrant{}
	}
	if state.AuthorizationPolicies == nil {
		state.AuthorizationPolicies = map[string]inference.InferenceAuthorizationPolicy{}
	}
	if state.GrantCommandResults == nil {
		state.GrantCommandResults = map[string]inference.InferenceCredentialGrant{}
	}
	if state.PolicyCommandResults == nil {
		state.PolicyCommandResults = map[string]inference.InferenceAuthorizationPolicy{}
	}
	if state.InferenceAttempts == nil {
		state.InferenceAttempts = map[string]inference.InferenceAttempt{}
	}
	if state.AppliedCommands == nil {
		state.AppliedCommands = map[string]string{}
	}
}

func cloneInferenceControlState(state inferenceControlState) (inferenceControlState, error) {
	raw, err := json.Marshal(state)
	if err != nil {
		return inferenceControlState{}, err
	}
	var out inferenceControlState
	if err := json.Unmarshal(raw, &out); err != nil {
		return inferenceControlState{}, err
	}
	normalizeInferenceControlState(&out)
	return out, nil
}

func cloneInferenceCatalogResource(item inference.InferenceCatalogResource) inference.InferenceCatalogResource {
	item.Labels = cloneControlLabels(item.Labels)
	return item
}

func cloneInferenceCatalogVersion(item inference.InferenceCatalogVersion) inference.InferenceCatalogVersion {
	raw, _ := json.Marshal(item)
	var out inference.InferenceCatalogVersion
	_ = json.Unmarshal(raw, &out)
	return out
}

func inferenceCatalogVersionFingerprint(item inference.InferenceCatalogVersion) string {
	if item.PriceDefinition == nil {
		// Preserve the format used by control-plane state versions 1 through 5.
		return inferenceControlHash(struct {
			Kind         inference.CatalogResourceKind
			ResourceID   string
			Scope        inference.ResourceScope
			Endpoint     *inference.EndpointVersionContract
			Model        *inference.ModelVersionContract
			Capability   *inference.CapabilityVersionContract
			Dependencies []catalogmodel.ResolvedDependency
		}{item.Kind, item.ResourceID, item.Scope, item.Endpoint, item.Model, item.Capability, item.ResolvedDependencies})
	}
	return inferenceControlHash(struct {
		Kind            inference.CatalogResourceKind
		ResourceID      string
		Scope           inference.ResourceScope
		PriceDefinition *inference.PriceDefinitionVersionContract
		Dependencies    []catalogmodel.ResolvedDependency
	}{item.Kind, item.ResourceID, item.Scope, item.PriceDefinition, item.ResolvedDependencies})
}

func inferenceCatalogVersionETag(item inference.InferenceCatalogVersion) string {
	return inferenceControlHash(struct {
		ID             string
		Fingerprint    string
		Lifecycle      catalogmodel.Lifecycle
		Readiness      catalogmodel.Readiness
		UpdateRevision uint64
		UpdateTime     time.Time
	}{item.ID, item.StructuralFingerprint, item.Lifecycle, item.Readiness, item.UpdateRevision, item.UpdateTime})
}

func inferenceCatalogResourceETag(item inference.InferenceCatalogResource) string {
	return inferenceControlHash(struct {
		ID              string
		Kind            inference.CatalogResourceKind
		Scope           inference.ResourceScope
		Key             string
		DisplayName     string
		Description     string
		ActiveVersionID string
		Labels          map[string]string
		UpdateRevision  uint64
		UpdateTime      time.Time
	}{item.ID, item.Kind, item.Scope, item.Key, item.DisplayName, item.Description, item.ActiveVersionID, item.Labels, item.UpdateRevision, item.UpdateTime})
}

func inferenceControlDigest(value any) string {
	mutation, ok := value.(inferenceControlMutation)
	if !ok {
		return inferenceControlHash(value)
	}
	mutation.CommandID = ""
	mutation.At = time.Time{}
	mutation.AuthorizationToken = ""
	if mutation.Resource != nil {
		resource := cloneInferenceCatalogResource(*mutation.Resource)
		resource.ETag = ""
		resource.CreateRevision = 0
		resource.UpdateRevision = 0
		resource.CreateTime = time.Time{}
		resource.UpdateTime = time.Time{}
		mutation.Resource = &resource
	}
	if mutation.CatalogVersion != nil {
		version := cloneInferenceCatalogVersion(*mutation.CatalogVersion)
		version.Version = 0
		version.ETag = ""
		version.CreateRevision = 0
		version.UpdateRevision = 0
		version.CreateTime = time.Time{}
		version.UpdateTime = time.Time{}
		mutation.CatalogVersion = &version
	}
	if mutation.Profile != nil {
		item := cloneInferenceProfile(*mutation.Profile)
		item.ETag, item.CreateRevision, item.UpdateRevision = "", 0, 0
		item.CreateTime, item.UpdateTime, item.DeleteTime = time.Time{}, time.Time{}, time.Time{}
		mutation.Profile = &item
	}
	if mutation.ProfileVersion != nil {
		item := cloneInferenceProfileVersion(*mutation.ProfileVersion)
		item.Version, item.CreateRevision, item.UpdateRevision = 0, 0, 0
		item.ETag, item.CreateTime, item.UpdateTime = "", time.Time{}, time.Time{}
		mutation.ProfileVersion = &item
	}
	if mutation.BudgetPolicy != nil {
		item := cloneInferenceBudgetPolicy(*mutation.BudgetPolicy)
		item.ETag, item.CreateRevision, item.UpdateRevision = "", 0, 0
		item.CreateTime, item.UpdateTime = time.Time{}, time.Time{}
		mutation.BudgetPolicy = &item
	}
	if mutation.BudgetPolicyVersion != nil {
		item := cloneInferenceBudgetPolicyVersion(*mutation.BudgetPolicyVersion)
		item.Version, item.CreateRevision, item.UpdateRevision = 0, 0, 0
		item.ETag, item.CreateTime, item.UpdateTime = "", time.Time{}, time.Time{}
		mutation.BudgetPolicyVersion = &item
	}
	if mutation.ClaimTombstone != nil {
		item := *mutation.ClaimTombstone
		item.CreateTime, item.UpdateTime = time.Time{}, time.Time{}
		mutation.ClaimTombstone = &item
	}
	if mutation.Credential != nil {
		item := cloneInferenceCredential(*mutation.Credential)
		item.ETag, item.AuthorizationRevisionToken = "", ""
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = 0, 0
		item.CreateRevision, item.UpdateRevision = 0, 0
		item.CreateTime, item.UpdateTime, item.RotateTime, item.RevokeTime, item.DeleteTime = time.Time{}, time.Time{}, time.Time{}, time.Time{}, time.Time{}
		mutation.Credential = &item
	}
	if mutation.CredentialSecret != nil {
		item := cloneInferenceCredentialSecretVersion(*mutation.CredentialSecret)
		item.Ciphertext = nil
		item.CreateRevision = 0
		item.AuthorizationToken = ""
		item.CreateTime = time.Time{}
		mutation.CredentialSecret = &item
	}
	if mutation.CredentialGrant != nil {
		item := cloneInferenceCredentialGrant(*mutation.CredentialGrant)
		item.Revision, item.CreateRevision, item.UpdateRevision = 0, 0, 0
		item.ETag, item.AuthorizationRevisionToken = "", ""
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = 0, 0
		item.CreateTime, item.UpdateTime, item.RevokeTime = time.Time{}, time.Time{}, time.Time{}
		mutation.CredentialGrant = &item
	}
	if mutation.AuthorizationPolicy != nil {
		item := cloneInferenceAuthorizationPolicy(*mutation.AuthorizationPolicy)
		item.Revision, item.CreateRevision, item.UpdateRevision = 0, 0, 0
		item.ETag, item.AuthorizationRevisionToken = "", ""
		item.GlobalAuthorizationRevision, item.SpaceAuthorizationRevision = 0, 0
		item.CreateTime, item.UpdateTime = time.Time{}, time.Time{}
		mutation.AuthorizationPolicy = &item
	}
	return inferenceControlHash(mutation)
}

func inferenceControlHash(value any) string {
	raw, _ := json.Marshal(value)
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:])
}

func inferenceControlCommandID(kind inferenceControlMutationKind, idempotencyKey string) string {
	if value := strings.TrimSpace(idempotencyKey); value != "" {
		return string(kind) + ":" + value
	}
	return string(kind) + ":" + uuid.NewString()
}

func cloneControlLabels(input map[string]string) map[string]string {
	if len(input) == 0 {
		return nil
	}
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func scopeKey(scope inference.ResourceScope) string { return scope.SpaceID + "\x00" + scope.DomainID }
