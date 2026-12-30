package admin

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	"github.com/myceldb/mycel/internal/encryption"
	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type credentialEncryptionHost struct {
	*runtimetest.Host
	service *encryption.Service
}

func (h credentialEncryptionHost) EncryptionService() *encryption.Service { return h.service }

func newManagedInferenceServiceWithTypeCatalog(t *testing.T) (*AdminInferenceService, *catalogservice.Module) {
	t.Helper()
	ctx := context.Background()
	inferenceModule := inferenceservice.NewModule()
	if result := inferenceModule.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
		t.Fatalf("inference init: %#v", result)
	}
	typeCatalog := catalogservice.NewModule()
	if result := typeCatalog.Init(ctx, runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))); !result.OK {
		t.Fatalf("catalog init: %#v", result)
	}
	return NewAdminInferenceService(nil, inferenceModule, fakeAuthorizer{allowed: true}).WithEmbeddingTypeCatalog(typeCatalog), typeCatalog
}

func newEncryptedManagedInferenceAPI(t *testing.T) (*AdminInferenceService, string) {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	enc, err := encryption.NewService(ctx, encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))})
	if err != nil {
		t.Fatal(err)
	}
	module := inferenceservice.NewModule()
	host := credentialEncryptionHost{Host: runtimetest.New(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil))), service: enc}
	if result := module.Init(ctx, host); !result.OK {
		t.Fatalf("inference init: %#v", result)
	}
	return NewAdminInferenceService(nil, module, fakeAuthorizer{allowed: true}), dataDir
}

func TestManagedQueryInvokePayloadPreservesDeferredEmbeddingCompletion(t *testing.T) {
	request := inferenceruntime.InvokeRequest{
		Resolve:                                 inferenceruntime.ResolveRequest{ActorPrincipalID: "caller"},
		DeferManagedEmbeddingCompletion:         true,
		ManagedEmbeddingCompletionFailureReason: "invalid_provider_response",
		AfterAuthorization:                      func(context.Context, inferenceruntime.ResolveResult) error { return nil },
		BeforeProviderAttempt:                   func(context.Context, inferenceruntime.ResolveResult) error { return nil },
		BeforeManagedEmbeddingCompletion:        func(context.Context, []float64) error { return nil },
	}
	encoded, err := json.Marshal(managedQueryInvokePayload(request))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "BeforeManagedEmbeddingCompletion") || strings.Contains(string(encoded), "AfterAuthorization") || strings.Contains(string(encoded), "BeforeProviderAttempt") {
		t.Fatalf("process-local callbacks leaked into managed invoke payload: %s", encoded)
	}
	var payload managedQueryInvokeRequest
	if err := json.Unmarshal(encoded, &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Resolve.ActorPrincipalID != "" || payload.DeferredInvoke == nil {
		t.Fatalf("deferred invocation is not protected from older leader handlers: %+v", payload)
	}
	forwarded := payload.DeferredInvoke.invokeRequest()
	if !forwarded.DeferManagedEmbeddingCompletion || forwarded.ManagedEmbeddingCompletionFailureReason != "invalid_provider_response" || forwarded.BeforeManagedEmbeddingCompletion != nil {
		t.Fatalf("forwarded invoke completion contract = %+v", forwarded)
	}

	completion := inferenceruntime.ManagedEmbeddingCompletionRequest{
		Receipt:       inferenceruntime.ManagedEmbeddingCompletionReceipt{AttemptID: uuid.NewString(), RequestID: "request-1"},
		FailureReason: "invalid_provider_response",
	}
	encoded, err = json.Marshal(managedQueryInvokeRequest{Completion: &completion})
	if err != nil {
		t.Fatal(err)
	}
	var completionPayload managedQueryInvokeRequest
	if err := json.Unmarshal(encoded, &completionPayload); err != nil {
		t.Fatal(err)
	}
	if completionPayload.Completion == nil || completionPayload.Completion.Receipt.AttemptID != completion.Receipt.AttemptID || completionPayload.Completion.FailureReason != completion.FailureReason {
		t.Fatalf("forwarded completion payload = %+v", completionPayload.Completion)
	}
}

func TestReplacementInferenceProfileAndBudgetAPILifecycle(t *testing.T) {
	ctx := authenticatedContext()
	service := newReplacementInferenceCatalogService(t)
	endpoint, err := service.CreateInferenceEndpoint(ctx, &adminv1.CreateInferenceEndpointRequest{Key: "managed-endpoint", DisplayName: "Managed endpoint", IdempotencyKey: "managed-endpoint", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY}})
	if err != nil {
		t.Fatal(err)
	}
	model, err := service.CreateInferenceModel(ctx, &adminv1.CreateInferenceModelRequest{Key: "managed-model", DisplayName: "Managed model", IdempotencyKey: "managed-model", InitialVersion: &adminv1.InferenceModelVersion{Kind: commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE, ProviderModelName: "fixture-chat", PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: "fixture", ContractVersion: 1, StructuralFingerprint: []byte("preprocessing")}, OutputContract: &commonv1.InferenceOutputContract{OutputSchemaId: "fixture-output", StructuralFingerprint: []byte("output")}}})
	if err != nil {
		t.Fatal(err)
	}
	capability, err := service.CreateInferenceCapability(ctx, &adminv1.CreateInferenceCapabilityRequest{Key: "managed-capability", DisplayName: "Managed capability", IdempotencyKey: "managed-capability", InitialVersion: &adminv1.InferenceCapabilityVersion{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE}})
	if err != nil {
		t.Fatal(err)
	}

	budget, err := service.CreateInferenceBudgetPolicy(ctx, &adminv1.CreateInferenceBudgetPolicyRequest{Key: "interactive", DisplayName: "Interactive", IdempotencyKey: "managed-budget"})
	if err != nil {
		t.Fatal(err)
	}
	budgetVersion, err := service.CreateInferenceBudgetPolicyVersion(ctx, &adminv1.CreateInferenceBudgetPolicyVersionRequest{InferenceBudgetPolicyId: budget.GetInferenceBudgetPolicy().GetInferenceBudgetPolicyId(), Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, Limits: &commonv1.InferenceBudgetLimits{MaximumRequests: 10, MaximumAttempts: 12, MaximumRetryAttempts: 2, MaximumConcurrentProviderCalls: 2, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE}, PolicyPrecondition: &commonv1.EtagPrecondition{Etag: budget.GetInferenceBudgetPolicy().GetEtag()}, IdempotencyKey: "managed-budget-v1"})
	if err != nil {
		t.Fatal(err)
	}
	activatedBudget, err := service.ActivateInferenceBudgetPolicyVersion(ctx, &adminv1.ActivateInferenceBudgetPolicyVersionRequest{InferenceBudgetPolicyVersionId: budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: budgetVersion.GetInferenceBudgetPolicyVersion().GetEtag()}, IdempotencyKey: "activate-managed-budget"})
	if err != nil || activatedBudget.GetInferenceBudgetPolicy().GetActiveVersionId() != budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId() {
		t.Fatalf("activated budget = %+v, %v", activatedBudget, err)
	}

	profile, err := service.CreateInferenceProfile(ctx, &adminv1.CreateInferenceProfileRequest{Key: "chat", DisplayName: "Chat", IdempotencyKey: "managed-profile"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := service.CreateInferenceProfileVersion(ctx, &adminv1.CreateInferenceProfileVersionRequest{InferenceProfileId: profile.GetInferenceProfile().GetInferenceProfileId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), PreprocessingContract: model.GetInitialVersion().GetModel().GetPreprocessingContract(), OutputContract: model.GetInitialVersion().GetModel().GetOutputContract(), PrivacyRequirement: &commonv1.InferencePrivacyRequirement{AllowedPrivacyClasses: []commonv1.InferencePrivacyClass{commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY}}, RoutePolicy: &commonv1.InferenceRoutePolicy{MaximumAttempts: 1, OrderedTargets: []*commonv1.InferenceRouteTarget{{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), CapabilityVersionId: capability.GetInitialVersion().GetInferenceCatalogVersionId(), Priority: 1}}}, BudgetPolicyVersionId: budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId(), ProfilePrecondition: &commonv1.EtagPrecondition{Etag: profile.GetInferenceProfile().GetEtag()}, IdempotencyKey: "managed-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(version.GetInferenceProfileVersion().GetStructuralFingerprint()) != 32 || len(version.GetInferenceProfileVersion().GetResolvedDependencies()) != 4 {
		t.Fatalf("profile version = %+v", version.GetInferenceProfileVersion())
	}
	activatedProfile, err := service.ActivateInferenceProfileVersion(ctx, &adminv1.ActivateInferenceProfileVersionRequest{InferenceProfileVersionId: version.GetInferenceProfileVersion().GetInferenceProfileVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: version.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: "activate-managed-profile"})
	if err != nil || activatedProfile.GetInferenceProfile().GetActiveVersionId() != version.GetInferenceProfileVersion().GetInferenceProfileVersionId() {
		t.Fatalf("activated profile = %+v, %v", activatedProfile, err)
	}
	listed, err := service.ListInferenceProfiles(ctx, &adminv1.ListInferenceProfilesRequest{})
	if err != nil || len(listed.GetInferenceProfiles()) != 1 {
		t.Fatalf("listed profiles = %+v, %v", listed, err)
	}
}

func TestReplacementInferenceAuthorizationAPILifecycle(t *testing.T) {
	ctx := authenticatedContext()
	service, _ := newManagedInferenceServiceWithTypeCatalog(t)
	endpoint, err := service.CreateInferenceEndpoint(ctx, &adminv1.CreateInferenceEndpointRequest{Key: "authorization-api-endpoint", DisplayName: "Authorization API endpoint", IdempotencyKey: "authorization-api-endpoint", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY, CredentialAuthTypes: []commonv1.InferenceCredentialAuthType{commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE}}})
	if err != nil {
		t.Fatal(err)
	}
	credential, err := service.CreateInferenceCredential(ctx, &adminv1.CreateInferenceCredentialRequest{Key: "authorization-api-credential", DisplayName: "Authorization API credential", EndpointId: endpoint.GetInferenceEndpoint().GetInferenceEndpointId(), AuthType: commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_NONE, IdempotencyKey: "authorization-api-credential"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	grant, err := service.CreateInferenceCredentialGrant(ctx, &adminv1.CreateInferenceCredentialGrantRequest{InferenceCredentialId: credential.GetCredential().GetInferenceCredentialId(), Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, ActorPrincipalIds: []string{actorID}, ExpireTime: timestamppb.New(time.Now().UTC().Add(time.Hour)), IdempotencyKey: "authorization-api-grant"})
	if err != nil {
		t.Fatal(err)
	}
	if grant.GetGrant().GetRevision() != 1 || grant.GetGrant().GetState() != commonv1.InferenceAuthorizationState_INFERENCE_AUTHORIZATION_STATE_ACTIVE || len(grant.GetGrant().GetAuthorizationRevision()) != 32 || len(grant.GetGrant().GetEtag()) != 32 {
		t.Fatalf("grant = %+v", grant.GetGrant())
	}
	listedGrants, err := service.ListInferenceCredentialGrants(ctx, &adminv1.ListInferenceCredentialGrantsRequest{InferenceCredentialId: credential.GetCredential().GetInferenceCredentialId(), State: []commonv1.InferenceAuthorizationState{commonv1.InferenceAuthorizationState_INFERENCE_AUTHORIZATION_STATE_ACTIVE}})
	if err != nil || len(listedGrants.GetGrants()) != 1 {
		t.Fatalf("listed grants = %+v, %v", listedGrants, err)
	}
	policy, err := service.CreateInferenceAuthorizationPolicy(ctx, &adminv1.CreateInferenceAuthorizationPolicyRequest{NoInference: true, Action: commonv1.InferencePolicyAction_INFERENCE_POLICY_ACTION_DENY, Priority: 100, IdempotencyKey: "authorization-api-policy"})
	if err != nil {
		t.Fatal(err)
	}
	if !policy.GetPolicy().GetNoInference() || policy.GetPolicy().GetState() != commonv1.InferenceAuthorizationState_INFERENCE_AUTHORIZATION_STATE_ACTIVE {
		t.Fatalf("policy = %+v", policy.GetPolicy())
	}
	expired, err := service.ExpireInferenceAuthorizationPolicy(ctx, &adminv1.ExpireInferenceAuthorizationPolicyRequest{InferenceAuthorizationPolicyId: policy.GetPolicy().GetInferenceAuthorizationPolicyId(), Reason: "policy retired", Precondition: &commonv1.EtagPrecondition{Etag: policy.GetPolicy().GetEtag()}, IdempotencyKey: "expire-authorization-api-policy"})
	if err != nil || expired.GetPolicy().GetState() != commonv1.InferenceAuthorizationState_INFERENCE_AUTHORIZATION_STATE_EXPIRED || expired.GetPolicy().GetRevision() != 2 {
		t.Fatalf("expired policy = %+v, %v", expired, err)
	}
	revoked, err := service.RevokeInferenceCredentialGrant(ctx, &adminv1.RevokeInferenceCredentialGrantRequest{InferenceCredentialGrantId: grant.GetGrant().GetInferenceCredentialGrantId(), Reason: "grant retired", Precondition: &commonv1.EtagPrecondition{Etag: grant.GetGrant().GetEtag()}, IdempotencyKey: "revoke-authorization-api-grant"})
	if err != nil || revoked.GetGrant().GetState() != commonv1.InferenceAuthorizationState_INFERENCE_AUTHORIZATION_STATE_REVOKED || revoked.GetGrant().GetRevision() != 2 {
		t.Fatalf("revoked grant = %+v, %v", revoked, err)
	}
}

func TestReplacementInferenceAttemptAndBudgetUsageAPI(t *testing.T) {
	ctx := authenticatedContext()
	service, _ := newEncryptedManagedInferenceAPI(t)
	module := service.inference.(*inferenceservice.Module)
	endpoint, err := service.CreateInferenceEndpoint(ctx, &adminv1.CreateInferenceEndpointRequest{Key: "attempt-api-endpoint", DisplayName: "Attempt API endpoint", IdempotencyKey: "attempt-api-endpoint", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY, CredentialAuthTypes: []commonv1.InferenceCredentialAuthType{commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER}}})
	if err != nil {
		t.Fatal(err)
	}
	model, err := service.CreateInferenceModel(ctx, &adminv1.CreateInferenceModelRequest{Key: "attempt-api-model", DisplayName: "Attempt API model", IdempotencyKey: "attempt-api-model", InitialVersion: &adminv1.InferenceModelVersion{Kind: commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE, ProviderModelName: "attempt-chat", PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: "attempt-api", ContractVersion: 1, StructuralFingerprint: []byte("attempt-preprocessing")}, OutputContract: &commonv1.InferenceOutputContract{OutputSchemaId: "attempt-output", StructuralFingerprint: []byte("attempt-output")}}})
	if err != nil {
		t.Fatal(err)
	}
	capability, err := service.CreateInferenceCapability(ctx, &adminv1.CreateInferenceCapabilityRequest{Key: "attempt-api-capability", DisplayName: "Attempt API capability", IdempotencyKey: "attempt-api-capability", InitialVersion: &adminv1.InferenceCapabilityVersion{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE, MaximumOutputTokens: 100}})
	if err != nil {
		t.Fatal(err)
	}
	credential, err := service.CreateInferenceCredential(ctx, &adminv1.CreateInferenceCredentialRequest{Key: "attempt-api-credential", DisplayName: "Attempt API credential", EndpointId: endpoint.GetInferenceEndpoint().GetInferenceEndpointId(), AuthType: commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER, SecretValue: []byte("attempt-api-secret"), IdempotencyKey: "attempt-api-credential"})
	if err != nil {
		t.Fatal(err)
	}
	budget, err := service.CreateInferenceBudgetPolicy(ctx, &adminv1.CreateInferenceBudgetPolicyRequest{Key: "attempt-api-budget", DisplayName: "Attempt API budget", IdempotencyKey: "attempt-api-budget"})
	if err != nil {
		t.Fatal(err)
	}
	budgetVersion, err := service.CreateInferenceBudgetPolicyVersion(ctx, &adminv1.CreateInferenceBudgetPolicyVersionRequest{InferenceBudgetPolicyId: budget.GetInferenceBudgetPolicy().GetInferenceBudgetPolicyId(), Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, Limits: &commonv1.InferenceBudgetLimits{MaximumRequests: 5, MaximumAttempts: 10, MaximumRetryAttempts: 5, MaximumConcurrentProviderCalls: 2, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE, MaximumBatchItems: 1, MaximumInputTokensPerRequest: 100, MaximumOutputTokensPerRequest: 50, MaximumInputTokens: 500, MaximumOutputTokens: 250, MaximumProviderMillisPerRequest: 5000, MaximumProviderMillis: 25000}, PolicyPrecondition: &commonv1.EtagPrecondition{Etag: budget.GetInferenceBudgetPolicy().GetEtag()}, IdempotencyKey: "attempt-api-budget-v1"})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := service.CreateInferenceProfile(ctx, &adminv1.CreateInferenceProfileRequest{Key: "attempt-api-profile", DisplayName: "Attempt API profile", IdempotencyKey: "attempt-api-profile"})
	if err != nil {
		t.Fatal(err)
	}
	profileVersion, err := service.CreateInferenceProfileVersion(ctx, &adminv1.CreateInferenceProfileVersionRequest{InferenceProfileId: profile.GetInferenceProfile().GetInferenceProfileId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), PreprocessingContract: model.GetInitialVersion().GetModel().GetPreprocessingContract(), OutputContract: model.GetInitialVersion().GetModel().GetOutputContract(), RoutePolicy: &commonv1.InferenceRoutePolicy{MaximumAttempts: 2, OrderedTargets: []*commonv1.InferenceRouteTarget{{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), CapabilityVersionId: capability.GetInitialVersion().GetInferenceCatalogVersionId(), CredentialId: credential.GetCredential().GetInferenceCredentialId(), Priority: 1, FailoverEligible: true}}}, BudgetPolicyVersionId: budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId(), ProfilePrecondition: &commonv1.EtagPrecondition{Etag: profile.GetInferenceProfile().GetEtag()}, IdempotencyKey: "attempt-api-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	grant, err := service.CreateInferenceCredentialGrant(ctx, &adminv1.CreateInferenceCredentialGrantRequest{InferenceCredentialId: credential.GetCredential().GetInferenceCredentialId(), Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, InferenceProfileVersionIds: []string{profileVersion.GetInferenceProfileVersion().GetInferenceProfileVersionId()}, CapabilityVersionIds: []string{capability.GetInitialVersion().GetInferenceCatalogVersionId()}, ActorPrincipalIds: []string{actorID}, IdempotencyKey: "attempt-api-grant"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.CreateInferenceAuthorizationPolicy(ctx, &adminv1.CreateInferenceAuthorizationPolicyRequest{Operations: []commonv1.InferenceOperation{commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT}, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_INTERACTIVE}, InferenceProfileVersionIds: []string{profileVersion.GetInferenceProfileVersion().GetInferenceProfileVersionId()}, CapabilityVersionIds: []string{capability.GetInitialVersion().GetInferenceCatalogVersionId()}, Action: commonv1.InferencePolicyAction_INFERENCE_POLICY_ACTION_ALLOW, IdempotencyKey: "attempt-api-policy"}); err != nil {
		t.Fatal(err)
	}
	workload := &commonv1.InferenceWorkloadScope{PrincipalId: actorID, RunId: uuid.NewString()}
	attempt, _, err := module.AdmitInferenceAttempt(ctx, inferenceservice.AdmitInferenceAttemptInput{AttemptID: uuid.NewString(), RequestID: uuid.NewString(), WorkloadScope: domainInferenceWorkloadScope(workload), ActorPrincipalID: actorID, Operation: "chat", UsageMode: "INTERACTIVE", ProfileVersionID: profileVersion.GetInferenceProfileVersion().GetInferenceProfileVersionId(), BatchItems: 1, ReservedInputTokens: 20, ReservedOutputTokens: 10, ReservedProviderMillis: 1000})
	if err != nil || attempt.CredentialGrantID != grant.GetGrant().GetInferenceCredentialGrantId() {
		t.Fatalf("admitted attempt = %+v, %v", attempt, err)
	}
	got, err := service.GetInferenceAttempt(ctx, &adminv1.GetInferenceAttemptRequest{InferenceAttemptId: attempt.ID})
	if err != nil || got.GetAttempt().GetState() != commonv1.InferenceAttemptState_INFERENCE_ATTEMPT_STATE_BUDGET_RESERVED || len(got.GetAttempt().GetAuthorizationRevision()) != 32 {
		t.Fatalf("get attempt = %+v, %v", got, err)
	}
	listed, err := service.ListInferenceAttempts(ctx, &adminv1.ListInferenceAttemptsRequest{RequestId: attempt.RequestID, State: []commonv1.InferenceAttemptState{commonv1.InferenceAttemptState_INFERENCE_ATTEMPT_STATE_BUDGET_RESERVED}})
	if err != nil || len(listed.GetAttempts()) != 1 {
		t.Fatalf("list attempts = %+v, %v", listed, err)
	}
	usage, err := service.GetInferenceBudgetUsage(ctx, &adminv1.GetInferenceBudgetUsageRequest{InferenceBudgetPolicyVersionId: budgetVersion.GetInferenceBudgetPolicyVersion().GetInferenceBudgetPolicyVersionId(), WorkloadScope: workload})
	if err != nil || usage.GetUsage().GetUsage().GetAttempts() != 1 || usage.GetUsage().GetUsage().GetActiveProviderCalls() != 1 || usage.GetUsage().GetObservedRevision().GetRevision() == 0 {
		t.Fatalf("budget usage = %+v, %v", usage, err)
	}
}

func domainInferenceWorkloadScope(value *commonv1.InferenceWorkloadScope) domaininference.InferenceWorkloadScope {
	return domaininference.InferenceWorkloadScope{PrincipalID: value.GetPrincipalId(), DefinitionVersionID: value.GetDefinitionVersionId(), ProcedureID: value.GetProcedureId(), AutomationID: value.GetAutomationId(), InvocationID: value.GetInvocationId(), RunID: value.GetRunId()}
}

func TestReplacementInferenceCredentialMetadataOnlyLifecycle(t *testing.T) {
	ctx := authenticatedContext()
	service, dataDir := newEncryptedManagedInferenceAPI(t)
	endpoint, err := service.CreateInferenceEndpoint(ctx, &adminv1.CreateInferenceEndpointRequest{Key: "credential-endpoint", DisplayName: "Credential endpoint", IdempotencyKey: "credential-endpoint", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY, CredentialAuthTypes: []commonv1.InferenceCredentialAuthType{commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER}}})
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte("managed-api-secret")
	created, err := service.CreateInferenceCredential(ctx, &adminv1.CreateInferenceCredentialRequest{Key: "primary", DisplayName: "Primary", EndpointId: endpoint.GetInferenceEndpoint().GetInferenceEndpointId(), AuthType: commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER, SecretValue: secret, IdempotencyKey: "managed-credential"})
	if err != nil {
		t.Fatal(err)
	}
	metadata := created.GetCredential()
	if metadata.GetCurrentSecretVersion() != 1 || metadata.GetSecretSuffix() == "" || metadata.GetSecretSuffix() == "cret" || len(metadata.GetAuthorizationRevision()) != 32 {
		t.Fatalf("credential metadata = %+v", metadata)
	}
	got, err := service.GetInferenceCredentialMetadata(ctx, &adminv1.GetInferenceCredentialMetadataRequest{InferenceCredentialId: metadata.GetInferenceCredentialId()})
	if err != nil || got.GetCredential().GetCurrentSecretVersion() != 1 {
		t.Fatalf("get credential = %+v, %v", got, err)
	}
	listed, err := service.ListInferenceCredentials(ctx, &adminv1.ListInferenceCredentialsRequest{EndpointId: endpoint.GetInferenceEndpoint().GetInferenceEndpointId(), Status: []commonv1.InferenceCredentialStatus{commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_ACTIVE}})
	if err != nil || len(listed.GetCredentials()) != 1 {
		t.Fatalf("list credentials = %+v, %v", listed, err)
	}
	rotated, err := service.RotateInferenceCredential(ctx, &adminv1.RotateInferenceCredentialRequest{InferenceCredentialId: metadata.GetInferenceCredentialId(), SecretValue: []byte("rotated-api-secret"), Precondition: &commonv1.EtagPrecondition{Etag: metadata.GetEtag()}, IdempotencyKey: "rotate-managed-credential"})
	if err != nil || rotated.GetCredential().GetCurrentSecretVersion() != 2 {
		t.Fatalf("rotate credential = %+v, %v", rotated, err)
	}
	revoked, err := service.SetInferenceCredentialStatus(ctx, &adminv1.SetInferenceCredentialStatusRequest{InferenceCredentialId: metadata.GetInferenceCredentialId(), Status: commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_REVOKED, Reason: "operator revocation", Precondition: &commonv1.EtagPrecondition{Etag: rotated.GetCredential().GetEtag()}, IdempotencyKey: "revoke-managed-credential"})
	if err != nil || revoked.GetCredential().GetStatus() != commonv1.InferenceCredentialStatus_INFERENCE_CREDENTIAL_STATUS_REVOKED || revoked.GetCredential().GetRevokeTime() == nil {
		t.Fatalf("revoke credential = %+v, %v", revoked, err)
	}
	deleted, err := service.DeleteInferenceCredential(ctx, &adminv1.DeleteInferenceCredentialRequest{InferenceCredentialId: metadata.GetInferenceCredentialId(), Precondition: &commonv1.EtagPrecondition{Etag: revoked.GetCredential().GetEtag()}, IdempotencyKey: "delete-managed-credential"})
	if err != nil || deleted.GetDeleteTime() == nil || len(deleted.GetAuthorizationRevision()) != 32 {
		t.Fatalf("delete credential = %+v, %v", deleted, err)
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "managed-api-secret") || strings.Contains(string(raw), "rotated-api-secret") {
		t.Fatal("credential state contains plaintext secret")
	}
}

func TestEmbeddingTypeClaimReconciliationUsesAuthoritativeProfileTombstone(t *testing.T) {
	ctx := authenticatedContext()
	service, typeCatalog := newManagedInferenceServiceWithTypeCatalog(t)
	typeItem, err := typeCatalog.CreateEmbeddingType(context.Background(), catalogservice.CreateEmbeddingTypeInput{Key: "profile-reconcile-type", DisplayName: "Profile reconcile type", SpaceID: "fixture/profile-reconcile/v1", Dimensions: 4, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: "profile-reconcile-type"})
	if err != nil {
		t.Fatal(err)
	}
	scope := domaininference.ResourceScope{SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	root := catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: uuid.NewString(), VersionID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID}
	claim, err := typeCatalog.ReserveUsageClaim(context.Background(), catalogservice.ReserveUsageClaimInput{EmbeddingTypeID: typeItem.ID, OwnerPartitionID: "system:inference-control-plane", Root: root, RootClass: catalogmodel.ClaimRootInferenceProfileVersion, OperationIdentity: "profile-reconcile-reservation"})
	if err != nil {
		t.Fatal(err)
	}
	module, ok := service.inference.(*inferenceservice.Module)
	if !ok {
		t.Fatal("managed inference module is unavailable")
	}
	if err := module.RecordAbandonedInferenceProfileClaim(context.Background(), scope, catalogmodel.LocalClaimTombstone{UsageClaimID: string(claim.ID), EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Root: root}, "record-profile-reconcile-abandoned"); err != nil {
		t.Fatal(err)
	}
	response, err := service.ReconcileEmbeddingTypeUsageClaims(ctx, &adminv1.ReconcileEmbeddingTypeUsageClaimsRequest{EmbeddingTypeId: string(typeItem.ID), IdempotencyKey: "reconcile-profile-claim"})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetOperation().GetState() != commonv1.OperationState_OPERATION_STATE_SUCCEEDED {
		t.Fatalf("reconcile operation = %+v", response.GetOperation())
	}
	claim, err = typeCatalog.GetUsageClaim(context.Background(), claim.ID)
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimReleased {
		t.Fatalf("profile claim state = %s, want RELEASED", claim.State)
	}
}

func TestReplacementEmbeddingProfileBindsAndReleasesGlobalTypeClaim(t *testing.T) {
	ctx := authenticatedContext()
	service, typeCatalog := newManagedInferenceServiceWithTypeCatalog(t)
	typeItem, err := typeCatalog.CreateEmbeddingType(context.Background(), catalogservice.CreateEmbeddingTypeInput{Key: "profile-type", DisplayName: "Profile type", SpaceID: "fixture/profile/v1", Dimensions: 8, NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}, IdempotencyKey: "profile-type"})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := service.CreateInferenceEndpoint(ctx, &adminv1.CreateInferenceEndpointRequest{Key: "embedding-endpoint", DisplayName: "Embedding endpoint", IdempotencyKey: "embedding-endpoint", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY}})
	if err != nil {
		t.Fatal(err)
	}
	model, err := service.CreateInferenceModel(ctx, &adminv1.CreateInferenceModelRequest{Key: "embedding-model", DisplayName: "Embedding model", IdempotencyKey: "embedding-model", InitialVersion: &adminv1.InferenceModelVersion{Kind: commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_EMBEDDING, ProviderModelName: "fixture-embedding", EmbeddingTypeId: string(typeItem.ID), EmbeddingTypeFingerprint: digestBytes(typeItem.StructuralFingerprint), PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: "fixture", ContractVersion: 1, StructuralFingerprint: []byte("embedding-preprocessing")}, OutputContract: &commonv1.InferenceOutputContract{EmbeddingTypeId: string(typeItem.ID), EmbeddingTypeFingerprint: digestBytes(typeItem.StructuralFingerprint), StructuralFingerprint: []byte("embedding-output")}}})
	if err != nil {
		t.Fatal(err)
	}
	capability, err := service.CreateInferenceCapability(ctx, &adminv1.CreateInferenceCapabilityRequest{Key: "embedding-capability", DisplayName: "Embedding capability", IdempotencyKey: "embedding-capability", InitialVersion: &adminv1.InferenceCapabilityVersion{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE}})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := service.CreateInferenceProfile(ctx, &adminv1.CreateInferenceProfileRequest{Key: "embedding", DisplayName: "Embedding", IdempotencyKey: "embedding-profile"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := service.CreateInferenceProfileVersion(ctx, &adminv1.CreateInferenceProfileVersionRequest{InferenceProfileId: profile.GetInferenceProfile().GetInferenceProfileId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_EMBEDDINGS, UsageModes: []commonv1.InferenceWorkloadMode{commonv1.InferenceWorkloadMode_INFERENCE_WORKLOAD_MODE_RETRIEVAL}, EmbeddingTypeId: string(typeItem.ID), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), PreprocessingContract: model.GetInitialVersion().GetModel().GetPreprocessingContract(), OutputContract: model.GetInitialVersion().GetModel().GetOutputContract(), RoutePolicy: &commonv1.InferenceRoutePolicy{MaximumAttempts: 1, OrderedTargets: []*commonv1.InferenceRouteTarget{{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), CapabilityVersionId: capability.GetInitialVersion().GetInferenceCatalogVersionId(), Priority: 1}}}, ProfilePrecondition: &commonv1.EtagPrecondition{Etag: profile.GetInferenceProfile().GetEtag()}, IdempotencyKey: "embedding-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	claimID := catalogmodel.UsageClaimID(version.GetInferenceProfileVersion().GetEmbeddingTypeUsageClaimId())
	claim, err := typeCatalog.GetUsageClaim(context.Background(), claimID)
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimBound || claim.RootClass != catalogmodel.ClaimRootInferenceProfileVersion || claim.OwnerPartitionID != "system:inference-control-plane" {
		t.Fatalf("bound profile claim = %+v", claim)
	}
	activated, err := service.ActivateInferenceProfileVersion(ctx, &adminv1.ActivateInferenceProfileVersionRequest{InferenceProfileVersionId: version.GetInferenceProfileVersion().GetInferenceProfileVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: version.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: "activate-embedding-profile"})
	if err != nil {
		t.Fatal(err)
	}
	deprecated, err := service.DeprecateInferenceProfileVersion(ctx, &adminv1.DeprecateInferenceProfileVersionRequest{InferenceProfileVersionId: version.GetInferenceProfileVersion().GetInferenceProfileVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: version.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: "deprecate-embedding-profile"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.RetireInferenceProfileVersion(ctx, &adminv1.RetireInferenceProfileVersionRequest{InferenceProfileVersionId: version.GetInferenceProfileVersion().GetInferenceProfileVersionId(), Precondition: &commonv1.EtagPrecondition{Etag: deprecated.GetInferenceProfileVersion().GetEtag()}, IdempotencyKey: "retire-embedding-profile"}); err != nil {
		t.Fatal(err)
	}
	current, err := service.GetInferenceProfile(ctx, &adminv1.GetInferenceProfileRequest{InferenceProfileId: activated.GetInferenceProfile().GetInferenceProfileId()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.DeleteInferenceProfile(ctx, &adminv1.DeleteInferenceProfileRequest{InferenceProfileId: current.GetInferenceProfile().GetInferenceProfileId(), Precondition: &commonv1.EtagPrecondition{Etag: current.GetInferenceProfile().GetEtag()}, IdempotencyKey: "delete-embedding-profile"}); err != nil {
		t.Fatal(err)
	}
	claim, err = typeCatalog.GetUsageClaim(context.Background(), claimID)
	if err != nil {
		t.Fatal(err)
	}
	if claim.State != catalogmodel.ClaimReleased {
		t.Fatalf("profile claim state = %s, want RELEASED", claim.State)
	}
}
