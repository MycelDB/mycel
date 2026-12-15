package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func createManagedProfileDependencies(t *testing.T, module *Module, scope inference.ResourceScope) (inference.InferenceCatalogVersion, inference.InferenceCatalogVersion, inference.InferenceCatalogVersion) {
	t.Helper()
	ctx := context.Background()
	endpointInput := endpointCatalogInput(scope, "profile-endpoint")
	endpointInput.InitialVersion.Endpoint.CredentialAuthTypes = []string{"NONE"}
	_, endpoint, err := module.CreateInferenceCatalogResource(ctx, endpointInput)
	if err != nil {
		t.Fatal(err)
	}
	_, model, err := module.CreateInferenceCatalogResource(ctx, modelCatalogInput(scope, "profile-model"))
	if err != nil {
		t.Fatal(err)
	}
	_, capability, err := module.CreateInferenceCatalogResource(ctx, CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceCapability, Scope: scope, Key: "profile-capability", DisplayName: "Profile capability", IdempotencyKey: "profile-capability", InitialVersion: inference.InferenceCatalogVersion{Capability: &inference.CapabilityVersionContract{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, Operation: string(inference.OperationChat), BatchingMode: "SINGLE"}}})
	if err != nil {
		t.Fatal(err)
	}
	return endpoint, model, capability
}

func TestInferenceProfileClaimLookupPersistsAuthoritativeTombstone(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	scope := inference.ResourceScope{SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	claimID := uuid.NewString()
	tombstone := catalogmodel.LocalClaimTombstone{UsageClaimID: claimID, EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: "type-fingerprint", Root: catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID}}
	module := newControlPlaneTestModule(t, dataDir)
	if err := module.RecordAbandonedInferenceProfileClaim(ctx, scope, tombstone, "abandoned-profile-claim"); err != nil {
		t.Fatal(err)
	}
	got, err := module.GetInferenceProfileClaim(ctx, scope, claimID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != catalogmodel.LocalClaimAbandoned || got.Root != tombstone.Root || got.EmbeddingTypeFingerprint != tombstone.EmbeddingTypeFingerprint {
		t.Fatalf("profile claim tombstone = %+v", got)
	}
	restarted := newControlPlaneTestModule(t, dataDir)
	got, err = restarted.GetInferenceProfileClaim(ctx, scope, claimID)
	if err != nil || got.State != catalogmodel.LocalClaimAbandoned {
		t.Fatalf("restarted profile claim tombstone = %+v, %v", got, err)
	}
	_, err = restarted.GetInferenceProfileClaim(ctx, inference.ResourceScope{SpaceID: uuid.NewString()}, claimID)
	if status.Code(err) != codes.NotFound {
		t.Fatalf("cross-scope claim lookup code = %v, want NOT_FOUND (err=%v)", status.Code(err), err)
	}
}

func TestManagedInferenceProfileAndBudgetLifecyclePersists(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	module := newControlPlaneTestModule(t, dataDir)
	scope := inference.ResourceScope{SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	endpoint, model, capability := createManagedProfileDependencies(t, module, scope)

	budget, err := module.CreateInferenceBudgetPolicy(ctx, CreateInferenceBudgetPolicyInput{Scope: scope, Key: "interactive", DisplayName: "Interactive budget", IdempotencyKey: "budget-root"})
	if err != nil {
		t.Fatal(err)
	}
	budgetVersion, err := module.CreateInferenceBudgetPolicyVersion(ctx, CreateInferenceBudgetPolicyVersionInput{PolicyID: budget.ID, Scope: scope, Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, Limits: inference.BudgetLimitsContract{MaximumRequests: 10, MaximumAttempts: 12, MaximumRetryAttempts: 2, MaximumConcurrentProviderCalls: 2, BatchingMode: "SINGLE", MaximumInputTokensPerRequest: 1024, MaximumOutputTokensPerRequest: 256}, ExpectedETag: budget.ETag, IdempotencyKey: "budget-v1"})
	if err != nil {
		t.Fatal(err)
	}
	budget, budgetVersion, err = module.ActivateInferenceBudgetPolicyVersion(ctx, scope, budgetVersion.ID, budgetVersion.ETag, "activate-budget")
	if err != nil || budget.ActiveVersionID != budgetVersion.ID {
		t.Fatalf("activate budget = %+v/%+v, %v", budget, budgetVersion, err)
	}

	profile, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: scope, Key: "chat", DisplayName: "Chat profile", IdempotencyKey: "profile-root"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := module.CreateInferenceProfileVersion(ctx, CreateInferenceProfileVersionInput{ProfileID: profile.ID, Scope: scope, Operation: string(inference.OperationChat), UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output, PrivacyRequirement: inference.PrivacyRequirementContract{AllowedPrivacyClasses: []string{"THIRD_PARTY"}}, RoutePolicy: inference.RoutePolicyContract{MaximumAttempts: 2, OrderedTargets: []inference.RouteTarget{{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: capability.ID, Priority: 1, FailoverEligible: true}}}, BudgetPolicyVersionID: budgetVersion.ID, ExpectedETag: profile.ETag, IdempotencyKey: "profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	if version.StructuralFingerprint == "" || len(version.ResolvedDependencies) != 4 {
		t.Fatalf("profile version = %+v", version)
	}
	profile, version, err = module.ActivateInferenceProfileVersion(ctx, scope, version.ID, version.ETag, "activate-profile")
	if err != nil || profile.ActiveVersionID != version.ID {
		t.Fatalf("activate profile = %+v/%+v, %v", profile, version, err)
	}
	capabilityRoot, err := module.GetInferenceCatalogResource(ctx, scope, inference.CatalogResourceCapability, capability.ResourceID)
	if err != nil {
		t.Fatal(err)
	}
	replacementCapability, err := module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{Kind: inference.CatalogResourceCapability, ResourceID: capabilityRoot.ID, Scope: scope, Capability: cloneJSON(capability.Capability), ExpectedETag: capabilityRoot.ETag, IdempotencyKey: "profile-capability-v2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.ActivateInferenceCatalogVersion(ctx, scope, replacementCapability.ID, replacementCapability.ETag, "activate-profile-capability-v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := module.RetireInferenceCatalogVersion(ctx, scope, capability.ID, capability.ETag, "retire-profile-capability-v1"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire profile dependency code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	retired, err := module.SetInferenceProfileVersionLifecycle(ctx, scope, version.ID, catalogmodel.LifecycleRetired, version.ETag, "retire-active")
	if err != nil || retired.Lifecycle != catalogmodel.LifecycleRetired {
		t.Fatalf("retire active profile version = %+v, %v", retired, err)
	}
	if _, err := module.RetireInferenceCatalogVersion(ctx, scope, capability.ID, capability.ETag, "retire-profile-capability-v1-after-profile"); err != nil {
		t.Fatalf("retire released profile dependency: %v", err)
	}
	profile, err = module.GetInferenceProfile(ctx, scope, profile.ID)
	if err != nil || profile.ActiveVersionID != "" {
		t.Fatalf("profile after retirement = %+v, %v", profile, err)
	}
	deleted, _, err := module.DeleteInferenceProfile(ctx, scope, profile.ID, profile.ETag, "delete-profile")
	if err != nil || deleted.DeleteTime.IsZero() {
		t.Fatalf("delete profile = %+v, %v", deleted, err)
	}

	restarted := newControlPlaneTestModule(t, dataDir)
	storedProfile, err := restarted.GetInferenceProfile(ctx, scope, profile.ID)
	if err != nil || storedProfile.DeleteTime.IsZero() {
		t.Fatalf("restarted profile = %+v, %v", storedProfile, err)
	}
	storedBudget, err := restarted.GetInferenceBudgetPolicy(ctx, scope, budget.ID)
	if err != nil || storedBudget.ActiveVersionID != budgetVersion.ID {
		t.Fatalf("restarted budget = %+v, %v", storedBudget, err)
	}
}

func TestManagedInferenceProfileFencesDependenciesPrivacyAndDefaults(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{}
	endpoint, model, capability := createManagedProfileDependencies(t, module, scope)
	profile, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: scope, Key: "fenced", DisplayName: "Fenced", IdempotencyKey: "fenced-profile"})
	if err != nil {
		t.Fatal(err)
	}
	base := CreateInferenceProfileVersionInput{ProfileID: profile.ID, Scope: scope, Operation: string(inference.OperationChat), UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output, RoutePolicy: inference.RoutePolicyContract{MaximumAttempts: 1, OrderedTargets: []inference.RouteTarget{{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: capability.ID, Priority: 1}}}, ExpectedETag: profile.ETag}
	privacy := base
	privacy.IdempotencyKey = "privacy-reject"
	privacy.PrivacyRequirement.DisallowThirdParty = true
	if _, err := module.CreateInferenceProfileVersion(ctx, privacy); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("privacy code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	mismatch := base
	mismatch.IdempotencyKey = "contract-reject"
	mismatch.Output.StructuralFingerprint = "wrong"
	if _, err := module.CreateInferenceProfileVersion(ctx, mismatch); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("contract code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	defaults := base
	defaults.IdempotencyKey = "default-reject"
	defaults.DefaultParameters = map[string]catalogmodel.ParameterValue{"unknown": {Kind: catalogmodel.ParameterString, String: "value"}}
	if _, err := module.CreateInferenceProfileVersion(ctx, defaults); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("default code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
}

func TestManagedInferenceSnapshotRestoresProfilesAndBudgets(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{}
	profile, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: scope, Key: "snapshot-profile", DisplayName: "Snapshot profile", IdempotencyKey: "snapshot-profile"})
	if err != nil {
		t.Fatal(err)
	}
	budget, err := module.CreateInferenceBudgetPolicy(ctx, CreateInferenceBudgetPolicyInput{Scope: scope, Key: "snapshot-budget", DisplayName: "Snapshot budget", IdempotencyKey: "snapshot-budget"})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := (AuthorizationRaftStateMachine{Module: module}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newControlPlaneTestModule(t, t.TempDir())
	if err := (AuthorizationRaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if got, err := restored.GetInferenceProfile(ctx, scope, profile.ID); err != nil || got.Key != profile.Key {
		t.Fatalf("restored profile = %+v, %v", got, err)
	}
	if got, err := restored.GetInferenceBudgetPolicy(ctx, scope, budget.ID); err != nil || got.Key != budget.Key {
		t.Fatalf("restored budget = %+v, %v", got, err)
	}
}

func TestManagedInferenceIdempotencyConflictAndScopeFence(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	input := CreateInferenceBudgetPolicyInput{Scope: scope, Key: "idem", DisplayName: "Idempotent", IdempotencyKey: "same-budget"}
	first, err := module.CreateInferenceBudgetPolicy(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := module.CreateInferenceBudgetPolicy(ctx, input)
	if err != nil || second.ID != first.ID || second.UpdateRevision != first.UpdateRevision {
		t.Fatalf("idempotent replay = %+v, %v", second, err)
	}
	input.DisplayName = "Changed"
	if _, err := module.CreateInferenceBudgetPolicy(ctx, input); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("idempotency conflict code = %v, want ALREADY_EXISTS (err=%v)", status.Code(err), err)
	}
	if _, err := module.GetInferenceBudgetPolicy(ctx, inference.ResourceScope{SpaceID: uuid.NewString()}, first.ID); status.Code(err) != codes.NotFound {
		t.Fatalf("wrong scope code = %v, want NOT_FOUND (err=%v)", status.Code(err), err)
	}
}
