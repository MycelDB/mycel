package service

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/inference/connectors"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type staticEmbeddingTypeResolver struct {
	item catalogmodel.EmbeddingType
	err  error
}

func (r staticEmbeddingTypeResolver) GetEmbeddingType(_ context.Context, id catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	if r.err != nil {
		return catalogmodel.EmbeddingType{}, r.err
	}
	if r.item.ID != id {
		return catalogmodel.EmbeddingType{}, status.Error(codes.NotFound, "embedding type not found")
	}
	return r.item, nil
}

type managedAttemptFixture struct {
	module     *Module
	scope      inference.ResourceScope
	actorID    string
	credential inference.InferenceCredential
	profile    inference.InferenceProfileVersion
	budget     inference.InferenceBudgetPolicyVersion
	grant      inference.InferenceCredentialGrant
	policy     inference.InferenceAuthorizationPolicy
	price      inference.InferenceCatalogVersion
}

func newManagedAttemptFixture(t *testing.T, limits inference.BudgetLimitsContract) managedAttemptFixture {
	return newManagedAttemptFixtureWithUsageModes(t, limits, []inference.WorkloadMode{inference.WorkloadInteractive})
}

func newManagedAttemptFixtureWithUsageModes(t *testing.T, limits inference.BudgetLimitsContract, usageModes []inference.WorkloadMode) managedAttemptFixture {
	t.Helper()
	ctx := context.Background()
	module := newEncryptedCredentialModule(t, t.TempDir(), newCredentialEncryptionService(t))
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	endpointRoot, endpoint, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "attempt-endpoint", "BEARER"))
	if err != nil {
		t.Fatal(err)
	}
	_, model, err := module.CreateInferenceCatalogResource(ctx, modelCatalogInput(scope, "attempt-model"))
	if err != nil {
		t.Fatal(err)
	}
	_, capability, err := module.CreateInferenceCatalogResource(ctx, CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceCapability, Scope: scope, Key: "attempt-capability", DisplayName: "Attempt capability", IdempotencyKey: "attempt-capability", InitialVersion: inference.InferenceCatalogVersion{Capability: &inference.CapabilityVersionContract{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, Operation: string(inference.OperationChat), BatchingMode: "SINGLE", MaximumOutputTokens: 512}}})
	if err != nil {
		t.Fatal(err)
	}
	var price inference.InferenceCatalogVersion
	if limits.PriceDefinitionVersionID == "test-authoritative-price" {
		_, price, err = module.CreateInferenceCatalogResource(ctx, CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourcePriceDefinition, Scope: scope, Key: "attempt-price", DisplayName: "Attempt price", IdempotencyKey: "attempt-price", InitialVersion: inference.InferenceCatalogVersion{PriceDefinition: &inference.PriceDefinitionVersionContract{Currency: "USD", CapabilityVersionIDs: []string{capability.ID}, FixedRequestMicros: 3, BatchItemMicros: 2, InputMicrosPerMillionTokens: 1_000_000, OutputMicrosPerMillionTokens: 2_000_000}}})
		if err != nil {
			t.Fatal(err)
		}
		limits.PriceDefinitionVersionID = price.ID
	}
	credential, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "attempt-credential", DisplayName: "Attempt credential", EndpointID: endpointRoot.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("attempt-provider-secret"), IdempotencyKey: "attempt-credential"})
	if err != nil {
		t.Fatal(err)
	}
	budgetRoot, err := module.CreateInferenceBudgetPolicy(ctx, CreateInferenceBudgetPolicyInput{Scope: scope, Key: "attempt-budget", DisplayName: "Attempt budget", IdempotencyKey: "attempt-budget"})
	if err != nil {
		t.Fatal(err)
	}
	budget, err := module.CreateInferenceBudgetPolicyVersion(ctx, CreateInferenceBudgetPolicyVersionInput{PolicyID: budgetRoot.ID, Scope: scope, Operations: []string{string(inference.OperationChat)}, UsageModes: append([]inference.WorkloadMode(nil), usageModes...), Limits: limits, ExpectedETag: budgetRoot.ETag, IdempotencyKey: "attempt-budget-v1"})
	if err != nil {
		t.Fatal(err)
	}
	profileRoot, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: scope, Key: "attempt-profile", DisplayName: "Attempt profile", IdempotencyKey: "attempt-profile"})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := module.CreateInferenceProfileVersion(ctx, CreateInferenceProfileVersionInput{ProfileID: profileRoot.ID, Scope: scope, Operation: string(inference.OperationChat), UsageModes: append([]inference.WorkloadMode(nil), usageModes...), ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output, RoutePolicy: inference.RoutePolicyContract{MaximumAttempts: 2, OrderedTargets: []inference.RouteTarget{{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: capability.ID, CredentialID: credential.ID, Priority: 1, FailoverEligible: true}}}, BudgetPolicyVersionID: budget.ID, ExpectedETag: profileRoot.ETag, IdempotencyKey: "attempt-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	grant, err := module.CreateInferenceCredentialGrant(ctx, CreateInferenceCredentialGrantInput{ResourceScope: scope, CredentialID: credential.ID, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: actorID}, Operations: []string{string(inference.OperationChat)}, UsageModes: append([]inference.WorkloadMode(nil), usageModes...), ProfileVersionIDs: []string{profile.ID}, CapabilityVersionIDs: []string{capability.ID}, ActorPrincipalIDs: []string{actorID}, IdempotencyKey: "attempt-grant"})
	if err != nil {
		t.Fatal(err)
	}
	policy, err := module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{ResourceScope: scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: actorID}, Operations: []string{string(inference.OperationChat)}, UsageModes: append([]inference.WorkloadMode(nil), usageModes...), ProfileVersionIDs: []string{profile.ID}, CapabilityVersionIDs: []string{capability.ID}, Action: inference.InferencePolicyRestrict, MaximumInputTokens: 100, MaximumOutputTokens: 50, IdempotencyKey: "attempt-policy"})
	if err != nil {
		t.Fatal(err)
	}
	return managedAttemptFixture{module: module, scope: scope, actorID: actorID, credential: credential, profile: profile, budget: budget, grant: grant, policy: policy, price: price}
}

func newManagedEmbeddingAttemptFixture(t *testing.T, dimensions uint32) managedAttemptFixture {
	t.Helper()
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	typeItem := catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(uuid.NewString()), Dimensions: dimensions, StructuralFingerprint: "managed-embedding-type-fingerprint", Lifecycle: catalogmodel.LifecycleActive}
	module.SetEmbeddingTypeResolver(staticEmbeddingTypeResolver{item: typeItem})
	endpointInput := endpointCatalogInput(scope, "embedding-attempt-endpoint")
	endpointInput.InitialVersion.Endpoint.CredentialAuthTypes = []string{"NONE"}
	_, endpoint, err := module.CreateInferenceCatalogResource(ctx, endpointInput)
	if err != nil {
		t.Fatal(err)
	}
	modelInput := modelCatalogInput(scope, "embedding-attempt-model")
	modelInput.InitialVersion.Model.Kind = string(inference.ModelKindEmbedding)
	modelInput.InitialVersion.Model.ProviderModelName = "text-embedding-3-small"
	modelInput.InitialVersion.Model.EmbeddingTypeID = string(typeItem.ID)
	modelInput.InitialVersion.Model.EmbeddingTypeFingerprint = typeItem.StructuralFingerprint
	modelInput.InitialVersion.Model.Output = inference.OutputContract{EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, StructuralFingerprint: "embedding-output-fingerprint"}
	_, model, err := module.CreateInferenceCatalogResource(ctx, modelInput)
	if err != nil {
		t.Fatal(err)
	}
	_, capability, err := module.CreateInferenceCatalogResource(ctx, CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceCapability, Scope: scope, Key: "embedding-attempt-capability", DisplayName: "Embedding attempt capability", IdempotencyKey: "embedding-attempt-capability", InitialVersion: inference.InferenceCatalogVersion{Capability: &inference.CapabilityVersionContract{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, Operation: string(inference.OperationEmbeddings), BatchingMode: "SINGLE"}}})
	if err != nil {
		t.Fatal(err)
	}
	budgetRoot, err := module.CreateInferenceBudgetPolicy(ctx, CreateInferenceBudgetPolicyInput{Scope: scope, Key: "embedding-attempt-budget", DisplayName: "Embedding attempt budget", IdempotencyKey: "embedding-attempt-budget"})
	if err != nil {
		t.Fatal(err)
	}
	limits := defaultManagedAttemptLimits()
	limits.MaximumOutputTokensPerRequest = 0
	limits.MaximumOutputTokens = 0
	budget, err := module.CreateInferenceBudgetPolicyVersion(ctx, CreateInferenceBudgetPolicyVersionInput{PolicyID: budgetRoot.ID, Scope: scope, Operations: []string{string(inference.OperationEmbeddings)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, Limits: limits, ExpectedETag: budgetRoot.ETag, IdempotencyKey: "embedding-attempt-budget-v1"})
	if err != nil {
		t.Fatal(err)
	}
	profileRoot, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: scope, Key: "embedding-attempt-profile", DisplayName: "Embedding attempt profile", IdempotencyKey: "embedding-attempt-profile"})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := module.CreateInferenceProfileVersion(ctx, CreateInferenceProfileVersionInput{ProfileID: profileRoot.ID, Scope: scope, Operation: string(inference.OperationEmbeddings), UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, EmbeddingTypeUsageClaimID: uuid.NewString(), ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output, RoutePolicy: inference.RoutePolicyContract{MaximumAttempts: 1, OrderedTargets: []inference.RouteTarget{{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: capability.ID, Priority: 1}}}, BudgetPolicyVersionID: budget.ID, ExpectedETag: profileRoot.ETag, IdempotencyKey: "embedding-attempt-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	policy, err := module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{ResourceScope: scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: actorID}, Operations: []string{string(inference.OperationEmbeddings)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ProfileVersionIDs: []string{profile.ID}, CapabilityVersionIDs: []string{capability.ID}, Action: inference.InferencePolicyRestrict, MaximumInputTokens: 100, IdempotencyKey: "embedding-attempt-policy"})
	if err != nil {
		t.Fatal(err)
	}
	return managedAttemptFixture{module: module, scope: scope, actorID: actorID, profile: profile, budget: budget, policy: policy}
}

func TestInferenceCredentialGrantMatchesDirectActorWithDelegationAllowList(t *testing.T) {
	scope := inference.ResourceScope{SpaceID: "space"}
	grant := inference.InferenceCredentialGrant{State: inference.InferenceAuthorizationActive, CredentialID: "credential", ResourceScope: scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: "principal"}, Operations: []string{string(inference.OperationEmbeddings)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ActorPrincipalIDs: []string{"principal"}, OnBehalfOfPrincipalIDs: []string{"principal"}}
	admission := inferenceAttemptAdmission{ResourceScope: scope, WorkloadScope: grant.WorkloadScope, ActorPrincipalID: "principal", Operation: string(inference.OperationEmbeddings), UsageMode: inference.WorkloadInteractive}
	attempt := inference.InferenceAttempt{CredentialID: "credential"}
	if !inferenceCredentialGrantMatches(grant, admission, attempt, time.Now().UTC()) {
		t.Fatal("direct actor request should not require an on-behalf-of match")
	}
	admission.OnBehalfOfPrincipalID = "other"
	if inferenceCredentialGrantMatches(grant, admission, attempt, time.Now().UTC()) {
		t.Fatal("delegated request with an unlisted on-behalf-of principal should be denied")
	}
	admission.OnBehalfOfPrincipalID = "principal"
	if !inferenceCredentialGrantMatches(grant, admission, attempt, time.Now().UTC()) {
		t.Fatal("delegated request with a listed on-behalf-of principal should be allowed")
	}
}

func embeddingManagedAttemptInput(f managedAttemptFixture) AdmitInferenceAttemptInput {
	return AdmitInferenceAttemptInput{AttemptID: uuid.NewString(), RequestID: uuid.NewString(), ResourceScope: f.scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: f.scope, PrincipalID: f.actorID, RunID: uuid.NewString()}, ActorPrincipalID: f.actorID, Operation: string(inference.OperationEmbeddings), UsageMode: inference.WorkloadInteractive, ProfileVersionID: f.profile.ID, BatchItems: 1, ReservedInputTokens: 20, ReservedProviderMillis: 1000}
}

func defaultManagedAttemptLimits() inference.BudgetLimitsContract {
	return inference.BudgetLimitsContract{MaximumRequests: 10, MaximumAttempts: 20, MaximumRetryAttempts: 10, MaximumConcurrentProviderCalls: 2, BatchingMode: "SINGLE", MaximumBatchItems: 1, MaximumInputTokensPerRequest: 100, MaximumOutputTokensPerRequest: 50, MaximumInputTokens: 1000, MaximumOutputTokens: 500, MaximumProviderMillisPerRequest: 5000, MaximumProviderMillis: 50000}
}

func managedAttemptInput(f managedAttemptFixture, attemptID, requestID string, providerMillis int64) AdmitInferenceAttemptInput {
	return AdmitInferenceAttemptInput{AttemptID: attemptID, RequestID: requestID, ResourceScope: f.scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: f.scope, PrincipalID: f.actorID, RunID: uuid.NewString()}, ActorPrincipalID: f.actorID, Operation: string(inference.OperationChat), UsageMode: inference.WorkloadInteractive, ProfileVersionID: f.profile.ID, BatchItems: 1, ReservedInputTokens: 20, ReservedOutputTokens: 10, ReservedProviderMillis: providerMillis}
}

func TestManagedInferenceAttemptAllowsBuiltInAutomationActorWithExplicitDelegation(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	onBehalfOf := uuid.NewString()
	grant, err := fixture.module.CreateInferenceCredentialGrant(ctx, CreateInferenceCredentialGrantInput{
		ResourceScope: fixture.scope, CredentialID: fixture.credential.ID,
		WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: fixture.scope, PrincipalID: builtInAutomationPrincipalID},
		Operations:    []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive},
		ProfileVersionIDs: []string{fixture.profile.ID}, CapabilityVersionIDs: append([]string(nil), fixture.grant.CapabilityVersionIDs...),
		ActorPrincipalIDs: []string{builtInAutomationPrincipalID}, OnBehalfOfPrincipalIDs: []string{onBehalfOf}, IdempotencyKey: "automation-managed-grant",
	})
	if err != nil {
		t.Fatalf("create automation credential grant: %v", err)
	}
	policy, err := fixture.module.CreateInferenceAuthorizationPolicy(ctx, CreateInferenceAuthorizationPolicyInput{
		ResourceScope: fixture.scope, WorkloadScope: inference.InferenceWorkloadScope{ResourceScope: fixture.scope, PrincipalID: builtInAutomationPrincipalID},
		Operations: []string{string(inference.OperationChat)}, UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive},
		ProfileVersionIDs: []string{fixture.profile.ID}, CapabilityVersionIDs: append([]string(nil), fixture.grant.CapabilityVersionIDs...),
		Action: inference.InferencePolicyAllow, IdempotencyKey: "automation-managed-policy",
	})
	if err != nil {
		t.Fatalf("create automation authorization policy: %v", err)
	}
	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 2000)
	input.ActorPrincipalID = builtInAutomationPrincipalID
	input.OnBehalfOfPrincipalID = onBehalfOf
	input.WorkloadScope.PrincipalID = builtInAutomationPrincipalID
	attempt, duplicate, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil || duplicate || attempt.State != inference.InferenceAttemptBudgetReserved || attempt.CredentialGrantID != grant.ID || attempt.AuthorizationPolicyID != policy.ID || attempt.ActorPrincipalID != builtInAutomationPrincipalID || attempt.OnBehalfOfPrincipalID != onBehalfOf {
		t.Fatalf("automation inference attempt=%+v duplicate=%v err=%v", attempt, duplicate, err)
	}
	snapshot, err := (AuthorizationRaftStateMachine{Module: fixture.module}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newEncryptedCredentialModule(t, t.TempDir(), newCredentialEncryptionService(t))
	if err := (AuthorizationRaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatalf("restore automation attempt snapshot: %v", err)
	}
	got, err := restored.GetInferenceAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil || got.ActorPrincipalID != builtInAutomationPrincipalID || got.OnBehalfOfPrincipalID != onBehalfOf {
		t.Fatalf("restored automation attempt=%+v err=%v", got, err)
	}
	if err := validateInferenceActorPrincipalID("not-a-principal"); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("arbitrary service actor should remain invalid, got %v", err)
	}
}

func TestAuthoritativeInferenceAttemptAdmissionStartCompletionReplayAndSnapshot(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	observer := &inferenceTestObserver{}
	fixture.module.SetObservabilityObserver(observer)
	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 2000)
	input.DataClasses = []string{"confidential", "customer_content"}
	attempt, duplicate, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil || duplicate || attempt.State != inference.InferenceAttemptBudgetReserved || attempt.Sequence == 0 || attempt.AuthorizationRevisionToken == "" || attempt.CredentialGrantID != fixture.grant.ID || attempt.AuthorizationPolicyID != fixture.policy.ID || !sameStringSet(attempt.DataClasses, input.DataClasses) {
		t.Fatalf("admitted attempt = %+v, duplicate=%v, err=%v", attempt, duplicate, err)
	}
	usage, err := fixture.module.GetInferenceBudgetUsage(ctx, fixture.scope, fixture.budget.ID, input.WorkloadScope)
	if err != nil || usage.Usage.Requests != 1 || usage.Usage.Attempts != 1 || usage.Usage.ActiveProviderCalls != 1 || usage.Usage.InputTokens != 20 || usage.Usage.OutputTokens != 10 {
		t.Fatalf("reserved usage = %+v, %v", usage, err)
	}
	started, err := fixture.module.StartInferenceProviderAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil || started.Attempt.State != inference.InferenceAttemptProviderStarted || !started.Attempt.ProviderStartFenced || string(started.Secret) != "attempt-provider-secret" {
		t.Fatalf("started attempt = %+v, secret=%q, err=%v", started.Attempt, started.Secret, err)
	}
	zeroCredentialBytes(started.Secret)
	if duplicateStart, err := fixture.module.StartInferenceProviderAttempt(ctx, fixture.scope, attempt.ID); !errors.Is(err, ErrInferenceAttemptAlreadyStarted) || len(duplicateStart.Secret) != 0 {
		t.Fatalf("duplicate provider start = %+v, err=%v", duplicateStart, err)
	}
	if _, err := fixture.module.RevokeInferenceCredentialGrant(ctx, fixture.scope, fixture.grant.ID, "revoked after provider start", fixture.grant.ETag, "revoke-attempt-grant"); err != nil {
		t.Fatal(err)
	}
	completed, err := fixture.module.CompleteInferenceAttempt(ctx, CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: inference.InferenceAttemptSucceeded, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, InputTokens: 12, OutputTokens: 4, ProviderMillis: 125, ProviderRequestID: "provider-request-1", TokenCountSource: "provider_reported"})
	if err != nil || completed.State != inference.InferenceAttemptSucceeded || completed.InputTokens != 12 || completed.OutputTokens != 4 || completed.ProviderMillis != 125 || !completed.UsageKnown || !completed.OutcomeKnown {
		t.Fatalf("completed attempt = %+v, %v", completed, err)
	}
	replayed, duplicate, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil || !duplicate || replayed.State != inference.InferenceAttemptSucceeded || replayed.Sequence != completed.Sequence {
		t.Fatalf("admission replay = %+v, duplicate=%v, err=%v", replayed, duplicate, err)
	}
	if attempts, _ := observer.snapshot(); !reflect.DeepEqual(attempts, []string{"query:succeeded"}) {
		t.Fatalf("attempt observations=%v", attempts)
	}
	usage, err = fixture.module.GetInferenceBudgetUsage(ctx, fixture.scope, fixture.budget.ID, input.WorkloadScope)
	if err != nil || usage.Usage.ActiveProviderCalls != 0 || usage.Usage.InputTokens != 12 || usage.Usage.OutputTokens != 4 || usage.Usage.ProviderMillis != 125 {
		t.Fatalf("completed usage = %+v, %v", usage, err)
	}
	events, err := fixture.module.ListInferenceAttemptEvents(ctx, fixture.scope, 0)
	if err != nil || len(events) != 3 || events[0].State != inference.InferenceAttemptBudgetReserved || events[1].State != inference.InferenceAttemptProviderStarted || events[2].State != inference.InferenceAttemptSucceeded {
		t.Fatalf("attempt events = %+v, %v", events, err)
	}
	cursor, err := fixture.module.NewInferenceAttemptWatchCursor(fixture.scope, events[1].Sequence, time.Now().UTC())
	if err != nil || fixture.module.ValidateInferenceAttemptWatchCursor(fixture.scope, cursor, time.Now().UTC()) != nil {
		t.Fatalf("attempt cursor = %+v, %v", cursor, err)
	}

	snapshot, err := (AuthorizationRaftStateMachine{Module: fixture.module}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	restored := newEncryptedCredentialModule(t, t.TempDir(), newCredentialEncryptionService(t))
	if err := (AuthorizationRaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if got, err := restored.GetInferenceAttempt(ctx, fixture.scope, attempt.ID); err != nil || got.State != inference.InferenceAttemptSucceeded || got.Sequence != completed.Sequence || !sameStringSet(got.DataClasses, input.DataClasses) {
		t.Fatalf("snapshot attempt = %+v, %v", got, err)
	}
	var corrupt inferenceSystemSnapshot
	if err := json.Unmarshal(snapshot, &corrupt); err != nil {
		t.Fatal(err)
	}
	item := corrupt.ControlPlane.InferenceAttempts[attempt.ID]
	item.SanitizedEvidence["prompt"] = "must never persist"
	corrupt.ControlPlane.InferenceAttempts[attempt.ID] = item
	corruptSnapshot, err := json.Marshal(corrupt)
	if err != nil {
		t.Fatal(err)
	}
	if err := (AuthorizationRaftStateMachine{Module: newEncryptedCredentialModule(t, t.TempDir(), newCredentialEncryptionService(t))}).RestoreSnapshot(corruptSnapshot); err == nil {
		t.Fatal("corrupt attempt evidence snapshot unexpectedly restored")
	}
}

func TestExecuteInferenceAttemptFencesProviderAndSuppressesDuplicateExecution(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	connector := &connectors.FakeConnector{Text: "managed attempt response"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1000)
	attempt, _, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	result, err := fixture.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: fixture.scope, AttemptID: attempt.ID, Input: "content that must not persist"})
	if err != nil || result.Text != "managed attempt response" || result.Attempt.State != inference.InferenceAttemptSucceeded || !result.Attempt.ProviderStartFenced {
		t.Fatalf("executed attempt = %+v, %v", result, err)
	}
	_, calls := connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls = %d, want 1", calls)
	}
	if _, err := fixture.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: fixture.scope, AttemptID: attempt.ID, Input: "duplicate content"}); !errors.Is(err, ErrInferenceAttemptAlreadyStarted) {
		t.Fatalf("duplicate execution error = %v, want already started", err)
	}
	_, calls = connector.Calls()
	if calls != 1 {
		t.Fatalf("provider calls after duplicate = %d, want 1", calls)
	}
	raw, err := fixture.module.GetInferenceAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "content that must not persist") || strings.Contains(string(encoded), "managed attempt response") || strings.Contains(string(encoded), "attempt-provider-secret") {
		t.Fatalf("attempt evidence contains sensitive request, response or secret material: %s", encoded)
	}
}

func TestManagedEmbeddingAttemptValidatesExactTypeDimensions(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedEmbeddingAttemptFixture(t, 4)
	connector := &connectors.FakeConnector{Vector: []float64{0.1, 0.2, 0.3, 0.4}}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, connector)
	attempt, _, err := fixture.module.AdmitInferenceAttempt(ctx, embeddingManagedAttemptInput(fixture))
	if err != nil {
		t.Fatal(err)
	}
	result, err := fixture.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: fixture.scope, AttemptID: attempt.ID, Input: "embed this"})
	if err != nil || result.Attempt.State != inference.InferenceAttemptSucceeded || len(result.Embedding) != 4 {
		t.Fatalf("valid embedding execution = %+v, %v", result, err)
	}

	mismatch := newManagedEmbeddingAttemptFixture(t, 4)
	mismatchConnector := &connectors.FakeConnector{Vector: []float64{0.1, 0.2, 0.3}}
	mismatch.module.SetConnector(inference.ConnectorOpenAICompatible, mismatchConnector)
	mismatchAttempt, _, err := mismatch.module.AdmitInferenceAttempt(ctx, embeddingManagedAttemptInput(mismatch))
	if err != nil {
		t.Fatal(err)
	}
	mismatchResult, err := mismatch.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: mismatch.scope, AttemptID: mismatchAttempt.ID, Input: "wrong dimensions"})
	if err == nil || mismatchResult.Attempt.State != inference.InferenceAttemptFailed || !mismatchResult.Attempt.ProviderStartFenced || mismatchResult.Attempt.ErrorReason != "connector_error" {
		t.Fatalf("dimension mismatch execution = %+v, %v", mismatchResult, err)
	}
	if calls, _ := mismatchConnector.Calls(); calls != 1 {
		t.Fatalf("dimension mismatch provider calls = %d, want 1", calls)
	}

	unresolved := newManagedEmbeddingAttemptFixture(t, 4)
	unresolved.module.SetEmbeddingTypeResolver(nil)
	unresolvedConnector := &connectors.FakeConnector{Vector: []float64{0.1, 0.2, 0.3, 0.4}}
	unresolved.module.SetConnector(inference.ConnectorOpenAICompatible, unresolvedConnector)
	unresolvedAttempt, _, err := unresolved.module.AdmitInferenceAttempt(ctx, embeddingManagedAttemptInput(unresolved))
	if err != nil {
		t.Fatal(err)
	}
	unresolvedResult, err := unresolved.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: unresolved.scope, AttemptID: unresolvedAttempt.ID, Input: "must not reach provider"})
	if status.Code(err) != codes.FailedPrecondition || unresolvedResult.Attempt.State != inference.InferenceAttemptFailed || unresolvedResult.Attempt.ProviderStartFenced || unresolvedResult.Attempt.ErrorReason != "route_contract_unavailable" {
		t.Fatalf("unresolved type execution = %+v, %v", unresolvedResult, err)
	}
	if calls, _ := unresolvedConnector.Calls(); calls != 0 {
		t.Fatalf("unresolved type provider calls = %d, want 0", calls)
	}

	changed := newManagedEmbeddingAttemptFixture(t, 4)
	changed.module.SetEmbeddingTypeResolver(staticEmbeddingTypeResolver{item: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(changed.profile.EmbeddingTypeID), Dimensions: 4, StructuralFingerprint: "changed-fingerprint", Lifecycle: catalogmodel.LifecycleActive}})
	changedConnector := &connectors.FakeConnector{Vector: []float64{0.1, 0.2, 0.3, 0.4}}
	changed.module.SetConnector(inference.ConnectorOpenAICompatible, changedConnector)
	changedAttempt, _, err := changed.module.AdmitInferenceAttempt(ctx, embeddingManagedAttemptInput(changed))
	if err != nil {
		t.Fatal(err)
	}
	changedResult, err := changed.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: changed.scope, AttemptID: changedAttempt.ID, Input: "changed type contract"})
	if status.Code(err) != codes.FailedPrecondition || changedResult.Attempt.State != inference.InferenceAttemptFailed || changedResult.Attempt.ProviderStartFenced || changedResult.Attempt.ErrorReason != "route_contract_unavailable" {
		t.Fatalf("changed type execution = %+v, %v", changedResult, err)
	}
	if calls, _ := changedConnector.Calls(); calls != 0 {
		t.Fatalf("changed type provider calls = %d, want 0", calls)
	}
}

func TestInferenceAttemptFaultBoundariesDoNotExposePartialState(t *testing.T) {
	ctx := context.Background()
	fixture := newManagedAttemptFixture(t, defaultManagedAttemptLimits())
	faults := &faultinject.Controller{}
	fixture.module.WithFaultInjection(faults)
	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1000)
	if err := faults.Arm(faultinject.ProviderAttemptReserve, 1, errors.New("reserve fault")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fixture.module.AdmitInferenceAttempt(ctx, input); err == nil {
		t.Fatal("reserve fault unexpectedly admitted an attempt")
	}
	if _, err := fixture.module.GetInferenceAttempt(ctx, fixture.scope, input.AttemptID); status.Code(err) != codes.NotFound {
		t.Fatalf("faulted reservation get code = %v, want NOT_FOUND (err=%v)", status.Code(err), err)
	}
	attempt, _, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	started, err := fixture.module.StartInferenceProviderAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	zeroCredentialBytes(started.Secret)
	if err := faults.Arm(faultinject.ProviderTerminalPublication, 1, errors.New("terminal fault")); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.module.CompleteInferenceAttempt(ctx, CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: inference.InferenceAttemptSucceeded, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, InputTokens: 1, OutputTokens: 1, ProviderMillis: 1}); err == nil {
		t.Fatal("terminal publication fault unexpectedly completed an attempt")
	}
	stored, err := fixture.module.GetInferenceAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil || stored.State != inference.InferenceAttemptProviderStarted {
		t.Fatalf("faulted terminal attempt = %+v, %v", stored, err)
	}
	if count, err := fixture.module.ReconcileInferenceAttempts(ctx, stored.ReservedUntil.Add(time.Millisecond), 10); err != nil || count != 1 {
		t.Fatalf("reconcile faulted terminal attempt = %d, %v", count, err)
	}
	stored, err = fixture.module.GetInferenceAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil || stored.State != inference.InferenceAttemptAmbiguous {
		t.Fatalf("reconciled faulted terminal attempt = %+v, %v", stored, err)
	}
}

func TestInferenceAttemptCostBudgetFailsClosedWithoutPriceAuthority(t *testing.T) {
	ctx := context.Background()
	limits := defaultManagedAttemptLimits()
	limits.Currency = "USD"
	limits.MaximumEstimatedCostMicros = 1000
	fixture := newManagedAttemptFixture(t, limits)
	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1000)
	input.ReservedCostMicros = 10
	attempt, _, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if !errors.Is(err, ErrInferenceAttemptDenied) || attempt.State != inference.InferenceAttemptDenied || attempt.ErrorReason != "price_definition_unavailable" {
		t.Fatalf("price authority denial = %+v, %v", attempt, err)
	}
	fake := &connectors.FakeConnector{Text: "must not run"}
	fixture.module.SetConnector(inference.ConnectorOpenAICompatible, fake)
	if _, err := fixture.module.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: fixture.scope, AttemptID: attempt.ID, Input: "must not run"}); !errors.Is(err, ErrInferenceAttemptAlreadyStarted) {
		t.Fatalf("denied attempt execution error = %v", err)
	}
	_, calls := fake.Calls()
	if calls != 0 {
		t.Fatalf("provider calls for denied cost attempt = %d, want 0", calls)
	}
}

func TestInferenceAttemptAuthoritativePricingReservesChargesAndFencesRetirement(t *testing.T) {
	ctx := context.Background()
	limits := defaultManagedAttemptLimits()
	limits.Currency = "USD"
	limits.PriceDefinitionVersionID = "test-authoritative-price"
	limits.MaximumEstimatedCostMicros = 60
	limits.MaximumBatchItems = 100
	fixture := newManagedAttemptFixture(t, limits)
	if fixture.price.ID == "" || len(fixture.budget.ResolvedDependencies) != 1 || fixture.budget.ResolvedDependencies[0].Identity.VersionID != fixture.price.ID {
		t.Fatalf("price dependency was not resolved: price=%+v budget=%+v", fixture.price, fixture.budget)
	}

	priceRoot, err := fixture.module.GetInferenceCatalogResource(ctx, fixture.scope, inference.CatalogResourcePriceDefinition, fixture.price.ResourceID)
	if err != nil {
		t.Fatal(err)
	}
	replacement, err := fixture.module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{Kind: inference.CatalogResourcePriceDefinition, ResourceID: priceRoot.ID, Scope: fixture.scope, ExpectedETag: priceRoot.ETag, IdempotencyKey: "attempt-price-v2", PriceDefinition: &inference.PriceDefinitionVersionContract{Currency: "USD", CapabilityVersionIDs: append([]string(nil), fixture.price.PriceDefinition.CapabilityVersionIDs...), FixedRequestMicros: 4, BatchItemMicros: 2, InputMicrosPerMillionTokens: 1_000_000, OutputMicrosPerMillionTokens: 2_000_000}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.module.ActivateInferenceCatalogVersion(ctx, fixture.scope, replacement.ID, replacement.ETag, "activate-attempt-price-v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.module.RetireInferenceCatalogVersion(ctx, fixture.scope, fixture.price.ID, fixture.price.ETag, "retire-referenced-price"); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "budget policy") {
		t.Fatalf("referenced price retirement code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}

	input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1000)
	attempt, _, err := fixture.module.AdmitInferenceAttempt(ctx, input)
	if err != nil || attempt.PriceDefinitionVersionID != fixture.price.ID || attempt.ReservedCostMicros != 45 || attempt.ChargedCostMicros != 45 {
		t.Fatalf("priced admission = %+v, %v", attempt, err)
	}
	started, err := fixture.module.StartInferenceProviderAttempt(ctx, fixture.scope, attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	zeroCredentialBytes(started.Secret)
	completed, err := fixture.module.CompleteInferenceAttempt(ctx, CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: inference.InferenceAttemptSucceeded, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, InputTokens: 12, OutputTokens: 4, ProviderMillis: 10})
	if err != nil || completed.ChargedCostMicros != 25 || completed.ReservedCostMicros != 45 {
		t.Fatalf("priced completion = %+v, %v", completed, err)
	}
	usage, err := fixture.module.GetInferenceBudgetUsage(ctx, fixture.scope, fixture.budget.ID, input.WorkloadScope)
	if err != nil || usage.Usage.EstimatedCostMicros != 25 {
		t.Fatalf("priced usage = %+v, %v", usage, err)
	}
	second := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1000)
	second.WorkloadScope = input.WorkloadScope
	denied, _, err := fixture.module.AdmitInferenceAttempt(ctx, second)
	if !errors.Is(err, ErrInferenceAttemptDenied) || denied.ErrorReason != "cost_limit_exhausted" || denied.PriceDefinitionVersionID != fixture.price.ID || denied.ReservedCostMicros != 45 {
		t.Fatalf("priced cost denial = %+v, %v", denied, err)
	}
}

func TestInferenceAttemptConcurrentAdmissionCannotOversubscribe(t *testing.T) {
	ctx := context.Background()
	limits := defaultManagedAttemptLimits()
	limits.MaximumConcurrentProviderCalls = 1
	fixture := newManagedAttemptFixture(t, limits)
	workload := inference.InferenceWorkloadScope{ResourceScope: fixture.scope, PrincipalID: fixture.actorID, RunID: uuid.NewString()}
	var wait sync.WaitGroup
	results := make(chan error, 16)
	for index := 0; index < 16; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			input := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1000)
			input.WorkloadScope = workload
			_, _, err := fixture.module.AdmitInferenceAttempt(ctx, input)
			results <- err
		}()
	}
	wait.Wait()
	close(results)
	accepted, denied := 0, 0
	for err := range results {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, ErrInferenceAttemptDenied):
			denied++
		default:
			t.Fatalf("unexpected concurrent admission error: %v", err)
		}
	}
	if accepted != 1 || denied != 15 {
		t.Fatalf("concurrent admissions accepted=%d denied=%d, want 1/15", accepted, denied)
	}
	usage, err := fixture.module.GetInferenceBudgetUsage(ctx, fixture.scope, fixture.budget.ID, workload)
	if err != nil || usage.Usage.ActiveProviderCalls != 1 || usage.Usage.Attempts != 1 {
		t.Fatalf("concurrent admission usage = %+v, %v", usage, err)
	}
}

func TestInferenceAttemptBudgetConcurrencyRevocationAndAmbiguity(t *testing.T) {
	ctx := context.Background()
	limits := defaultManagedAttemptLimits()
	limits.MaximumConcurrentProviderCalls = 1
	fixture := newManagedAttemptFixture(t, limits)
	firstInput := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 20)
	first, _, err := fixture.module.AdmitInferenceAttempt(ctx, firstInput)
	if err != nil {
		t.Fatal(err)
	}
	secondInput := managedAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 20)
	secondInput.WorkloadScope = firstInput.WorkloadScope
	denied, _, err := fixture.module.AdmitInferenceAttempt(ctx, secondInput)
	if !errors.Is(err, ErrInferenceAttemptDenied) || denied.State != inference.InferenceAttemptDenied || denied.ErrorReason != "concurrency_limit_exhausted" {
		t.Fatalf("concurrency denial = %+v, %v", denied, err)
	}
	if _, err := fixture.module.RevokeInferenceCredentialGrant(ctx, fixture.scope, fixture.grant.ID, "pre-start revocation", fixture.grant.ETag, "pre-start-revoke"); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.module.StartInferenceProviderAttempt(ctx, fixture.scope, first.ID); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("revoked provider start code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	failed, err := fixture.module.CompleteInferenceAttempt(ctx, CompleteInferenceAttemptInput{AttemptID: first.ID, State: inference.InferenceAttemptFailed, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, ErrorReason: "authorization_revoked"})
	if err != nil || failed.InputTokens != 0 || failed.OutputTokens != 0 || failed.ProviderMillis != 0 {
		t.Fatalf("pre-start failed attempt = %+v, %v", failed, err)
	}

	fixture2 := newManagedAttemptFixture(t, limits)
	ambiguousInput := managedAttemptInput(fixture2, uuid.NewString(), uuid.NewString(), 500)
	ambiguous, _, err := fixture2.module.AdmitInferenceAttempt(ctx, ambiguousInput)
	if err != nil {
		t.Fatal(err)
	}
	start, err := fixture2.module.StartInferenceProviderAttempt(ctx, fixture2.scope, ambiguous.ID)
	if err != nil {
		t.Fatal(err)
	}
	zeroCredentialBytes(start.Secret)
	count, err := fixture2.module.ReconcileInferenceAttempts(ctx, ambiguous.ReservedUntil.Add(time.Millisecond), 10)
	if err != nil || count != 1 {
		t.Fatalf("reconciled attempts = %d, %v", count, err)
	}
	stored, err := fixture2.module.GetInferenceAttempt(ctx, fixture2.scope, ambiguous.ID)
	if err != nil || stored.State != inference.InferenceAttemptAmbiguous || stored.OutcomeKnown || stored.InputTokens != ambiguous.ReservedInputTokens || stored.ProviderMillis != ambiguous.ReservedProviderMillis {
		t.Fatalf("ambiguous attempt = %+v, %v", stored, err)
	}
	usage, err := fixture2.module.GetInferenceBudgetUsage(ctx, fixture2.scope, fixture2.budget.ID, ambiguousInput.WorkloadScope)
	if err != nil || usage.Usage.AmbiguousAttempts != 1 || usage.Usage.ActiveProviderCalls != 1 {
		t.Fatalf("ambiguous usage = %+v, %v", usage, err)
	}
}
