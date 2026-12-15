package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInferenceAuthorizationGrantPolicyLifecycleReplayRecoveryAndSnapshot(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	module := newControlPlaneTestModule(t, dataDir)
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	endpoint, _, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "authorization-none-endpoint", "NONE"))
	if err != nil {
		t.Fatal(err)
	}
	credential, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "authorization-none", DisplayName: "Authorization none", EndpointID: endpoint.ID, AuthType: inference.CredentialAuthNone, IdempotencyKey: "authorization-none"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	grantInput := CreateInferenceCredentialGrantInput{ResourceScope: scope, CredentialID: credential.ID, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: actorID}, Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ActorPrincipalIDs: []string{actorID}, Priority: 20, ExpireTime: time.Now().UTC().Add(time.Hour), IdempotencyKey: "authorization-grant"}
	grant, err := module.CreateInferenceCredentialGrant(ctx, grantInput)
	if err != nil {
		t.Fatal(err)
	}
	if grant.Revision != 1 || grant.State != inference.InferenceAuthorizationActive || grant.ETag == "" || grant.AuthorizationRevisionToken == "" || grant.GlobalAuthorizationRevision <= credential.GlobalAuthorizationRevision || grant.SpaceAuthorizationRevision == 0 {
		t.Fatalf("created grant = %+v", grant)
	}
	replayed, err := module.CreateInferenceCredentialGrant(ctx, grantInput)
	if err != nil || replayed.Revision != grant.Revision || replayed.UpdateRevision != grant.UpdateRevision || replayed.AuthorizationRevisionToken != grant.AuthorizationRevisionToken {
		t.Fatalf("grant replay = %+v, %v", replayed, err)
	}
	conflict := grantInput
	conflict.Operations = []string{string(inference.OperationClassify)}
	if _, err := module.CreateInferenceCredentialGrant(ctx, conflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("grant conflict code = %v, want ALREADY_EXISTS (err=%v)", status.Code(err), err)
	}
	policy, err := module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{ResourceScope: scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: actorID}, Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, Action: inference.InferencePolicyRestrict, PrivacyRequirement: inference.PrivacyRequirementContract{AllowedPrivacyClasses: []string{"PRIVATE"}}, MaximumInputTokens: 1024, MaximumOutputTokens: 256, MaximumRequestsPerRun: 4, DataClasses: []string{"customer-private"}, Priority: 30, ExpireTime: time.Now().UTC().Add(2 * time.Hour), IdempotencyKey: "authorization-policy"})
	if err != nil {
		t.Fatal(err)
	}
	if policy.Revision != 1 || policy.State != inference.InferenceAuthorizationActive || policy.GlobalAuthorizationRevision <= grant.GlobalAuthorizationRevision || policy.AuthorizationRevisionToken == grant.AuthorizationRevisionToken {
		t.Fatalf("created policy = %+v", policy)
	}
	expired, err := module.ExpireInferenceAuthorizationPolicy(ctx, scope, policy.ID, "policy no longer applies", policy.ETag, "expire-authorization-policy")
	if err != nil {
		t.Fatal(err)
	}
	if expired.State != inference.InferenceAuthorizationExpired || expired.Revision != 2 || expired.ExpireReason == "" || expired.AuthorizationRevisionToken == policy.AuthorizationRevisionToken {
		t.Fatalf("expired policy = %+v", expired)
	}
	revoked, err := module.RevokeInferenceCredentialGrant(ctx, scope, grant.ID, "actor access removed", grant.ETag, "revoke-authorization-grant")
	if err != nil {
		t.Fatal(err)
	}
	if revoked.State != inference.InferenceAuthorizationRevoked || revoked.Revision != 2 || revoked.RevokeTime.IsZero() || revoked.AuthorizationRevisionToken == grant.AuthorizationRevisionToken {
		t.Fatalf("revoked grant = %+v", revoked)
	}
	credential, err = module.SetInferenceCredentialStatus(ctx, scope, credential.ID, inference.ManagedCredentialRevoked, "credential retired", credential.ETag, "revoke-authorization-credential")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.DeleteInferenceCredential(ctx, scope, credential.ID, credential.ETag, "delete-authorization-credential"); err != nil {
		t.Fatal(err)
	}
	originalCreate, err := module.CreateInferenceCredentialGrant(ctx, grantInput)
	if err != nil || originalCreate.Revision != 1 || originalCreate.State != inference.InferenceAuthorizationActive || originalCreate.UpdateRevision != grant.UpdateRevision {
		t.Fatalf("grant replay after credential deletion = %+v, %v", originalCreate, err)
	}

	restarted := newControlPlaneTestModule(t, dataDir)
	storedGrant, err := restarted.GetInferenceCredentialGrant(ctx, scope, grant.ID)
	if err != nil || storedGrant.State != inference.InferenceAuthorizationRevoked || storedGrant.Revision != 2 {
		t.Fatalf("restarted grant = %+v, %v", storedGrant, err)
	}
	storedPolicy, err := restarted.GetInferenceAuthorizationPolicy(ctx, scope, policy.ID)
	if err != nil || storedPolicy.State != inference.InferenceAuthorizationExpired || storedPolicy.Revision != 2 {
		t.Fatalf("restarted policy = %+v, %v", storedPolicy, err)
	}
	snapshot, err := (AuthorizationRaftStateMachine{Module: restarted}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newControlPlaneTestModule(t, t.TempDir())
	if err := (AuthorizationRaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if got, err := restored.GetInferenceCredentialGrant(ctx, scope, grant.ID); err != nil || got.State != inference.InferenceAuthorizationRevoked {
		t.Fatalf("snapshot grant = %+v, %v", got, err)
	}
	var corrupt inferenceSystemSnapshot
	if err := json.Unmarshal(snapshot, &corrupt); err != nil {
		t.Fatal(err)
	}
	corruptGrant := corrupt.ControlPlane.CredentialGrants[grant.ID]
	corruptGrant.AuthorizationRevisionToken = "not-an-opaque-token"
	corrupt.ControlPlane.CredentialGrants[grant.ID] = corruptGrant
	corruptSnapshot, err := json.Marshal(corrupt)
	if err != nil {
		t.Fatal(err)
	}
	if err := (AuthorizationRaftStateMachine{Module: newControlPlaneTestModule(t, t.TempDir())}).RestoreSnapshot(corruptSnapshot); err == nil {
		t.Fatal("corrupt inference authorization snapshot unexpectedly restored")
	}
}

func TestInferenceAuthorizationReferencesFenceCatalogRetirement(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{}
	endpointRoot, endpoint, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "authorization-fence-endpoint", "NONE"))
	if err != nil {
		t.Fatal(err)
	}
	_, model, err := module.CreateInferenceCatalogResource(ctx, modelCatalogInput(scope, "authorization-fence-model"))
	if err != nil {
		t.Fatal(err)
	}
	capabilityRoot, capability, err := module.CreateInferenceCatalogResource(ctx, CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceCapability, Scope: scope, Key: "authorization-fence-capability", DisplayName: "Authorization fence capability", IdempotencyKey: "authorization-fence-capability", InitialVersion: inference.InferenceCatalogVersion{Capability: &inference.CapabilityVersionContract{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, Operation: string(inference.OperationChat), BatchingMode: "SINGLE"}}})
	if err != nil {
		t.Fatal(err)
	}
	credential, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "authorization-fence-credential", DisplayName: "Authorization fence credential", EndpointID: endpointRoot.ID, AuthType: inference.CredentialAuthNone, IdempotencyKey: "authorization-fence-credential"})
	if err != nil {
		t.Fatal(err)
	}
	grant, err := module.CreateInferenceCredentialGrant(ctx, CreateInferenceCredentialGrantInput{ResourceScope: scope, CredentialID: credential.ID, Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, CapabilityVersionIDs: []string{capability.ID}, ActorPrincipalIDs: []string{uuid.NewString()}, IdempotencyKey: "authorization-fence-grant"})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{ResourceScope: scope, Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, CapabilityVersionIDs: []string{capability.ID}, Action: inference.InferencePolicyAllow, IdempotencyKey: "authorization-fence-policy"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{Kind: inference.CatalogResourceCapability, ResourceID: capabilityRoot.ID, Scope: scope, Capability: capability.Capability, ExpectedETag: capabilityRoot.ETag, IdempotencyKey: "authorization-fence-capability-v2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.ActivateInferenceCatalogVersion(ctx, scope, second.ID, second.ETag, "activate-authorization-fence-capability-v2"); err != nil {
		t.Fatal(err)
	}
	deprecated, err := module.GetInferenceCatalogVersion(ctx, scope, capability.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.RetireInferenceCatalogVersion(ctx, scope, capability.ID, deprecated.ETag, "retire-referenced-capability"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire referenced capability code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.RevokeInferenceCredentialGrant(ctx, scope, grant.ID, "grant retired", grant.ETag, "revoke-authorization-fence-grant"); err != nil {
		t.Fatal(err)
	}
	if _, err := module.RetireInferenceCatalogVersion(ctx, scope, capability.ID, deprecated.ETag, "retire-policy-referenced-capability"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire policy-referenced capability code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.ExpireInferenceAuthorizationPolicy(ctx, scope, policy.ID, "policy retired", policy.ETag, "expire-authorization-fence-policy"); err != nil {
		t.Fatal(err)
	}
	if retired, err := module.RetireInferenceCatalogVersion(ctx, scope, capability.ID, deprecated.ETag, "retire-unreferenced-capability"); err != nil || retired.Lifecycle != "RETIRED" {
		t.Fatalf("retired capability = %+v, %v", retired, err)
	}
}

func TestInferenceAuthorizationScopesAndEffectiveExpiry(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	systemScope := inference.ResourceScope{}
	spaceScope := inference.ResourceScope{SpaceID: uuid.NewString()}
	otherSpace := inference.ResourceScope{SpaceID: uuid.NewString()}
	endpoint, _, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(systemScope, "system-authorization-none-endpoint", "NONE"))
	if err != nil {
		t.Fatal(err)
	}
	credential, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: systemScope, Key: "system-authorization-none", DisplayName: "System authorization none", EndpointID: endpoint.ID, AuthType: inference.CredentialAuthNone, IdempotencyKey: "system-authorization-none"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	grant, err := module.CreateInferenceCredentialGrant(ctx, CreateInferenceCredentialGrantInput{ResourceScope: systemScope, CredentialID: credential.ID, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: spaceScope}, Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ActorPrincipalIDs: []string{actorID}, ExpireTime: time.Now().UTC().Add(20 * time.Millisecond), IdempotencyKey: "system-to-space-grant"})
	if err != nil {
		t.Fatal(err)
	}
	if grant.WorkloadScope.ResourceScope != spaceScope {
		t.Fatalf("grant workload scope = %+v", grant.WorkloadScope.ResourceScope)
	}
	if _, err := module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{ResourceScope: spaceScope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: otherSpace}, Action: inference.InferencePolicyDeny, NoInference: true, IdempotencyKey: "cross-space-policy"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-space policy code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
	time.Sleep(30 * time.Millisecond)
	effective, err := module.GetInferenceCredentialGrant(ctx, systemScope, grant.ID)
	if err != nil {
		t.Fatal(err)
	}
	if effective.State != inference.InferenceAuthorizationExpired || effective.Revision != 1 || effective.ETag != grant.ETag {
		t.Fatalf("effective expired grant = %+v", effective)
	}
	module.controlMu.RLock()
	authoritative := module.controlState.CredentialGrants[grant.ID]
	module.controlMu.RUnlock()
	if authoritative.State != inference.InferenceAuthorizationActive {
		t.Fatalf("time-based expiry mutated authoritative grant: %+v", authoritative)
	}
}
