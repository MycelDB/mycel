package app

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/inference/connectors"
	inferencemodel "github.com/myceldb/mycel/internal/inference/model"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	runtimetest "github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type phase3EInferenceFixture struct {
	scope    inferencemodel.ResourceScope
	actorID  string
	profile  inferencemodel.InferenceProfileVersion
	primary  inferencemodel.InferenceCatalogVersion
	failover inferencemodel.InferenceCatalogVersion
	workload inferencemodel.InferenceWorkloadScope
}

func TestPhase3EInferenceAttemptLostResponseFailoverWatchResumeAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	cluster := newPhaseDIntegrationCluster(t, 1)
	cluster.start(ctx, t)
	defer cluster.close()
	cluster.waitForLeaders(ctx, t)

	leader := cluster.systemLeader(ctx, t)
	for _, node := range cluster.nodes {
		seedPhase3ELegacyCatalog(ctx, t, node.inference)
	}
	migrationFollower := leader%3 + 1
	if _, err := cluster.nodes[migrationFollower].inference.MigrateLegacyInferenceResources(ctx, nil); status.Code(err) != codes.Unavailable {
		t.Fatalf("follower legacy migration error=%v, want UNAVAILABLE", err)
	}
	migration, err := cluster.nodes[leader].inference.MigrateLegacyInferenceResources(ctx, nil)
	if err != nil || len(migration.MigratedResourceIDs) != 3 {
		t.Fatalf("leader legacy migration=%+v err=%v", migration, err)
	}
	if err := consensus.WaitUntil(ctx, 20*time.Millisecond, func() bool {
		report, migrationErr := cluster.nodes[migrationFollower].inference.MigrateLegacyInferenceResources(ctx, nil)
		return migrationErr == nil && len(report.ExistingResourceIDs) == 3
	}); err != nil {
		t.Fatalf("legacy migration did not converge to follower: %v", err)
	}
	fixture := createPhase3EInferenceFixture(ctx, t, cluster.nodes[leader].inference)

	attemptID := uuid.NewString()
	requestID := uuid.NewString()
	reserved, _, err := cluster.nodes[leader].inference.AdmitInferenceAttempt(ctx, phase3EAttemptInput(fixture, attemptID, requestID, 1, 250))
	if err != nil {
		t.Fatal(err)
	}
	faults := &faultinject.Controller{}
	if err := faults.Arm(faultinject.ProviderTerminalPublication, 1, errors.New("provider response publication unavailable")); err != nil {
		t.Fatal(err)
	}
	leaderConnector := &connectors.FakeConnector{Text: "provider response must not enter attempt evidence"}
	cluster.nodes[leader].inference.SetConnector(inferencemodel.ConnectorFake, leaderConnector)
	cluster.nodes[leader].inference.WithFaultInjection(faults)
	result, err := cluster.nodes[leader].inference.ExecuteInferenceAttempt(ctx, inferenceservice.ExecuteInferenceAttemptInput{ResourceScope: fixture.scope, AttemptID: reserved.ID, Prompt: "sensitive prompt must not enter attempt evidence"})
	if err == nil || !strings.Contains(err.Error(), "provider response publication unavailable") {
		t.Fatalf("ExecuteInferenceAttempt() result=%+v err=%v", result, err)
	}
	if _, calls := leaderConnector.Calls(); calls != 1 {
		t.Fatalf("provider calls=%d, want 1", calls)
	}
	started, err := cluster.nodes[leader].inference.GetInferenceAttempt(ctx, fixture.scope, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if started.State != inferencemodel.InferenceAttemptProviderStarted || !started.ProviderStartFenced || started.OutcomeKnown {
		t.Fatalf("started attempt=%+v", started)
	}
	encoded, err := json.Marshal(started)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "sensitive prompt") || strings.Contains(string(encoded), "provider response") {
		t.Fatalf("attempt evidence leaked provider input/output: %s", encoded)
	}
	cursor, err := cluster.nodes[leader].inference.NewInferenceAttemptWatchCursor(fixture.scope, started.Sequence, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}

	leader = cluster.promoteGroup(ctx, t, consensus.SystemGroupID, leader%3+1)
	failoverConnector := &connectors.FakeConnector{Text: "must not be called"}
	cluster.nodes[leader].inference.SetConnector(inferencemodel.ConnectorFake, failoverConnector)
	duplicate, err := cluster.nodes[leader].inference.ExecuteInferenceAttempt(ctx, inferenceservice.ExecuteInferenceAttemptInput{ResourceScope: fixture.scope, AttemptID: attemptID, Prompt: "retry"})
	if !errors.Is(err, inferenceservice.ErrInferenceAttemptAlreadyStarted) || duplicate.Attempt.State != inferencemodel.InferenceAttemptProviderStarted {
		t.Fatalf("duplicate execution result=%+v err=%v", duplicate, err)
	}
	if _, calls := failoverConnector.Calls(); calls != 0 {
		t.Fatalf("failover provider calls=%d, want 0", calls)
	}
	if delay := time.Until(started.ReservedUntil.Add(20 * time.Millisecond)); delay > 0 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(delay):
		}
	}
	follower := leader%3 + 1
	followerReconciler := inferenceservice.NewInferenceAttemptReconciler(inferenceservice.InferenceAttemptReconcilerConfig{Enabled: true, BatchSize: 10}, cluster.nodes[follower].inference)
	if count, err := followerReconciler.RunOnce(ctx); err != nil || count != 0 {
		t.Fatalf("follower reconcile count=%d err=%v", count, err)
	}
	reconciler := inferenceservice.NewInferenceAttemptReconciler(inferenceservice.InferenceAttemptReconcilerConfig{Enabled: true, BatchSize: 10}, cluster.nodes[leader].inference)
	count, err := reconciler.RunOnce(ctx)
	if err != nil || count != 1 {
		t.Fatalf("reconcile count=%d err=%v", count, err)
	}
	ambiguous, err := cluster.nodes[leader].inference.GetInferenceAttempt(ctx, fixture.scope, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if ambiguous.State != inferencemodel.InferenceAttemptAmbiguous || ambiguous.ErrorReason != "provider_outcome_ambiguous" || ambiguous.UsageKnown || ambiguous.OutcomeKnown || ambiguous.ProviderDurationKnown {
		t.Fatalf("ambiguous attempt=%+v", ambiguous)
	}
	if err := cluster.nodes[leader].inference.ValidateInferenceAttemptWatchCursor(fixture.scope, cursor, time.Now().UTC()); err != nil {
		t.Fatalf("resume cursor after failover: %v", err)
	}
	events, err := cluster.nodes[leader].inference.ListInferenceAttemptEvents(ctx, fixture.scope, cursor.Sequence)
	if err != nil || len(events) != 1 || events[0].State != inferencemodel.InferenceAttemptAmbiguous || events[0].Sequence != ambiguous.Sequence {
		t.Fatalf("resumed events=%+v err=%v", events, err)
	}

	failRequestID := uuid.NewString()
	firstID := uuid.NewString()
	first, _, err := cluster.nodes[leader].inference.AdmitInferenceAttempt(ctx, phase3EAttemptInput(fixture, firstID, failRequestID, 1, 2_000))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.nodes[leader].inference.StartInferenceProviderAttempt(ctx, fixture.scope, first.ID); err != nil {
		t.Fatal(err)
	}
	failed, err := cluster.nodes[leader].inference.CompleteInferenceAttempt(ctx, inferenceservice.CompleteInferenceAttemptInput{AttemptID: first.ID, State: inferencemodel.InferenceAttemptFailed, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, InputTokens: 10, ProviderMillis: 1, ErrorReason: "provider_unavailable", TokenCountSource: "provider_reported"})
	if err != nil || failed.State != inferencemodel.InferenceAttemptFailed {
		t.Fatalf("primary failure=%+v err=%v", failed, err)
	}
	secondID := uuid.NewString()
	second, _, err := cluster.nodes[leader].inference.AdmitInferenceAttempt(ctx, phase3EAttemptInput(fixture, secondID, failRequestID, 2, 2_000))
	if err != nil {
		t.Fatal(err)
	}
	if !second.Retry || second.RetryIndex != 1 || second.EndpointVersionID != fixture.failover.ID || second.EndpointVersionID == fixture.primary.ID {
		t.Fatalf("deterministic failover attempt=%+v", second)
	}
	if _, err := cluster.nodes[leader].inference.StartInferenceProviderAttempt(ctx, fixture.scope, second.ID); err != nil {
		t.Fatal(err)
	}
	completion := inferenceservice.CompleteInferenceAttemptInput{AttemptID: second.ID, State: inferencemodel.InferenceAttemptSucceeded, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, InputTokens: 9, OutputTokens: 3, ProviderMillis: 2, ProviderRequestID: "provider-request-redacted", TokenCountSource: "provider_reported"}
	completed, err := cluster.nodes[leader].inference.CompleteInferenceAttempt(ctx, completion)
	if err != nil {
		t.Fatal(err)
	}
	revision, err := cluster.nodes[leader].inference.InferenceControlPlaneRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	leader = cluster.promoteGroup(ctx, t, consensus.SystemGroupID, leader%3+1)
	replayed, err := cluster.nodes[leader].inference.CompleteInferenceAttempt(ctx, completion)
	if err != nil {
		t.Fatal(err)
	}
	replayedRevision, err := cluster.nodes[leader].inference.InferenceControlPlaneRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.ID != completed.ID || replayed.Sequence != completed.Sequence || replayed.UpdateRevision != completed.UpdateRevision || replayedRevision != revision {
		t.Fatalf("terminal replay=%+v revision=%d, want sequence=%d update_revision=%d revision=%d", replayed, replayedRevision, completed.Sequence, completed.UpdateRevision, revision)
	}
	third, _, err := cluster.nodes[leader].inference.AdmitInferenceAttempt(ctx, phase3EAttemptInput(fixture, uuid.NewString(), failRequestID, 2, 2_000))
	var denied inferenceservice.InferenceAttemptAdmissionError
	if !errors.As(err, &denied) || denied.Reason != "profile_attempt_limit_exhausted" || third.State != inferencemodel.InferenceAttemptDenied {
		t.Fatalf("retry budget result=%+v err=%v", third, err)
	}

	cluster.restart(ctx, t)
	cluster.waitForLeaders(ctx, t)
	leader = cluster.systemLeader(ctx, t)
	restoredAmbiguous, err := cluster.nodes[leader].inference.GetInferenceAttempt(ctx, fixture.scope, ambiguous.ID)
	if err != nil || restoredAmbiguous.State != inferencemodel.InferenceAttemptAmbiguous || restoredAmbiguous.Sequence != ambiguous.Sequence {
		t.Fatalf("restored ambiguous=%+v err=%v", restoredAmbiguous, err)
	}
	restoredCompleted, err := cluster.nodes[leader].inference.GetInferenceAttempt(ctx, fixture.scope, completed.ID)
	if err != nil || restoredCompleted.State != inferencemodel.InferenceAttemptSucceeded || restoredCompleted.Sequence != completed.Sequence {
		t.Fatalf("restored completed=%+v err=%v", restoredCompleted, err)
	}
	if err := cluster.nodes[leader].inference.ValidateInferenceAttemptWatchCursor(fixture.scope, cursor, time.Now().UTC()); err != nil {
		t.Fatalf("resume cursor after restart: %v", err)
	}
}

func seedPhase3ELegacyCatalog(ctx context.Context, t *testing.T, module *inferenceservice.Module) {
	t.Helper()
	endpointID := uuid.MustParse("00000000-0000-4000-8000-000000003e01")
	modelID := uuid.MustParse("00000000-0000-4000-8000-000000003e02")
	capabilityID := uuid.MustParse("00000000-0000-4000-8000-000000003e03")
	if _, err := module.UpsertDerivedEndpoint(ctx, inferencemodel.Endpoint{ID: endpointID, Key: "phase-3e-legacy-endpoint", DisplayName: "Phase 3E legacy endpoint", ConnectorType: inferencemodel.ConnectorFake, BaseURL: "http://127.0.0.1", NetworkClass: inferencemodel.NetworkClassLocal, PrivacyClass: inferencemodel.PrivacyClassLocalOnly, AuthTypes: []inferencemodel.CredentialAuthType{inferencemodel.CredentialAuthNone}, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := module.UpsertDerivedModel(ctx, inferencemodel.Model{ID: modelID, Key: "phase-3e-legacy-model", DisplayName: "Phase 3E legacy model", Kind: inferencemodel.ModelKindGenerative, ProviderModelName: "phase-3e-legacy-model", InputModalities: []string{"text"}, OutputModalities: []string{"text"}, ContextTokens: 1_024, MaxOutputTokens: 128, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := module.UpsertDerivedCapability(ctx, inferencemodel.Capability{ID: capabilityID, Key: "phase-3e-legacy-capability", EndpointID: endpointID, ModelID: modelID, Operation: inferencemodel.OperationChat, BatchingMode: inferencemodel.BatchingModeSingle, MaxBatchItems: 1, MaxInputTokens: 100, MaxOutputTokens: 50, Enabled: true}); err != nil {
		t.Fatal(err)
	}
}

func createPhase3EInferenceFixture(ctx context.Context, t *testing.T, module *inferenceservice.Module) phase3EInferenceFixture {
	t.Helper()
	scope := inferencemodel.ResourceScope{SpaceID: uuid.NewString()}
	_, primaryEndpoint, err := module.CreateInferenceCatalogResource(ctx, phase3EEndpointInput(scope, "phase-3e-primary"))
	if err != nil {
		t.Fatal(err)
	}
	_, failoverEndpoint, err := module.CreateInferenceCatalogResource(ctx, phase3EEndpointInput(scope, "phase-3e-failover"))
	if err != nil {
		t.Fatal(err)
	}
	_, model, err := module.CreateInferenceCatalogResource(ctx, inferenceservice.CreateInferenceCatalogResourceInput{Kind: inferencemodel.CatalogResourceModel, Scope: scope, Key: "phase-3e-model", DisplayName: "Phase 3E model", IdempotencyKey: "phase-3e-model", InitialVersion: inferencemodel.InferenceCatalogVersion{Model: &inferencemodel.ModelVersionContract{Kind: string(inferencemodel.ModelKindGenerative), ProviderModelName: "phase-3e-model", InputModalities: []string{"text"}, OutputModalities: []string{"text"}, ContextTokens: 1_024, MaximumOutputTokens: 128, Preprocessing: inferencemodel.PreprocessingContract{ContractID: "phase-3e-preprocessing", ContractVersion: 1, StructuralFingerprint: "phase-3e-preprocessing-v1"}, Output: inferencemodel.OutputContract{OutputSchemaID: "phase-3e-text", StructuralFingerprint: "phase-3e-output-v1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	_, primaryCapability, err := module.CreateInferenceCatalogResource(ctx, phase3ECapabilityInput(scope, "phase-3e-primary-capability", primaryEndpoint.ID, model.ID))
	if err != nil {
		t.Fatal(err)
	}
	_, failoverCapability, err := module.CreateInferenceCatalogResource(ctx, phase3ECapabilityInput(scope, "phase-3e-failover-capability", failoverEndpoint.ID, model.ID))
	if err != nil {
		t.Fatal(err)
	}
	budgetRoot, err := module.CreateInferenceBudgetPolicy(ctx, inferenceservice.CreateInferenceBudgetPolicyInput{Scope: scope, Key: "phase-3e-budget", DisplayName: "Phase 3E budget", IdempotencyKey: "phase-3e-budget"})
	if err != nil {
		t.Fatal(err)
	}
	budget, err := module.CreateInferenceBudgetPolicyVersion(ctx, inferenceservice.CreateInferenceBudgetPolicyVersionInput{PolicyID: budgetRoot.ID, Scope: scope, Operations: []string{string(inferencemodel.OperationChat)}, UsageModes: []inferencemodel.WorkloadMode{inferencemodel.WorkloadInteractive}, Limits: inferencemodel.BudgetLimitsContract{MaximumRequests: 10, MaximumAttempts: 10, MaximumRetryAttempts: 5, MaximumConcurrentProviderCalls: 2, BatchingMode: "SINGLE", MaximumBatchItems: 10, MaximumInputTokensPerRequest: 100, MaximumOutputTokensPerRequest: 50, MaximumInputTokens: 1_000, MaximumOutputTokens: 500, MaximumProviderMillisPerRequest: 5_000, MaximumProviderMillis: 50_000}, ExpectedETag: budgetRoot.ETag, IdempotencyKey: "phase-3e-budget-v1"})
	if err != nil {
		t.Fatal(err)
	}
	profileRoot, err := module.CreateInferenceProfile(ctx, inferenceservice.CreateInferenceProfileInput{Scope: scope, Key: "phase-3e-profile", DisplayName: "Phase 3E profile", IdempotencyKey: "phase-3e-profile"})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := module.CreateInferenceProfileVersion(ctx, inferenceservice.CreateInferenceProfileVersionInput{ProfileID: profileRoot.ID, Scope: scope, Operation: string(inferencemodel.OperationChat), UsageModes: []inferencemodel.WorkloadMode{inferencemodel.WorkloadInteractive}, ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output, RoutePolicy: inferencemodel.RoutePolicyContract{MaximumAttempts: 2, OrderedTargets: []inferencemodel.RouteTarget{{EndpointVersionID: primaryEndpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: primaryCapability.ID, Priority: 1}, {EndpointVersionID: failoverEndpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: failoverCapability.ID, Priority: 2, FailoverEligible: true}}}, BudgetPolicyVersionID: budget.ID, ExpectedETag: profileRoot.ETag, IdempotencyKey: "phase-3e-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	actorID := uuid.NewString()
	workload := inferencemodel.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: actorID, RunID: uuid.NewString()}
	if _, err := module.CreateInferenceAuthorizationPolicy(ctx, inferenceservice.CreateInferenceAuthorizationPolicyInput{ResourceScope: scope, WorkloadScope: workload, Operations: []string{string(inferencemodel.OperationChat)}, UsageModes: []inferencemodel.WorkloadMode{inferencemodel.WorkloadInteractive}, ProfileVersionIDs: []string{profile.ID}, CapabilityVersionIDs: []string{primaryCapability.ID, failoverCapability.ID}, Action: inferencemodel.InferencePolicyRestrict, MaximumInputTokens: 100, MaximumOutputTokens: 50, IdempotencyKey: "phase-3e-policy"}); err != nil {
		t.Fatal(err)
	}
	return phase3EInferenceFixture{scope: scope, actorID: actorID, profile: profile, primary: primaryEndpoint, failover: failoverEndpoint, workload: workload}
}

func phase3EEndpointInput(scope inferencemodel.ResourceScope, key string) inferenceservice.CreateInferenceCatalogResourceInput {
	return inferenceservice.CreateInferenceCatalogResourceInput{Kind: inferencemodel.CatalogResourceEndpoint, Scope: scope, Key: key, DisplayName: key, IdempotencyKey: key, InitialVersion: inferencemodel.InferenceCatalogVersion{Endpoint: &inferencemodel.EndpointVersionContract{ConnectorType: string(inferencemodel.ConnectorFake), EndpointURL: "http://127.0.0.1", NetworkClass: "LOCAL", PrivacyClass: "LOCAL_ONLY", CredentialAuthTypes: []string{"NONE"}}}}
}

func phase3ECapabilityInput(scope inferencemodel.ResourceScope, key, endpointVersionID, modelVersionID string) inferenceservice.CreateInferenceCatalogResourceInput {
	return inferenceservice.CreateInferenceCatalogResourceInput{Kind: inferencemodel.CatalogResourceCapability, Scope: scope, Key: key, DisplayName: key, IdempotencyKey: key, InitialVersion: inferencemodel.InferenceCatalogVersion{Capability: &inferencemodel.CapabilityVersionContract{EndpointVersionID: endpointVersionID, ModelVersionID: modelVersionID, Operation: string(inferencemodel.OperationChat), BatchingMode: "SINGLE", MaximumInputTokens: 100, MaximumOutputTokens: 50}}}
}

func phase3EAttemptInput(fixture phase3EInferenceFixture, attemptID, requestID string, priority uint32, providerMillis int64) inferenceservice.AdmitInferenceAttemptInput {
	return inferenceservice.AdmitInferenceAttemptInput{AttemptID: attemptID, RequestID: requestID, ResourceScope: fixture.scope, WorkloadScope: fixture.workload, ActorPrincipalID: fixture.actorID, Operation: string(inferencemodel.OperationChat), UsageMode: inferencemodel.WorkloadInteractive, ProfileVersionID: fixture.profile.ID, RoutePriority: priority, BatchItems: 1, ReservedInputTokens: 20, ReservedOutputTokens: 10, ReservedProviderMillis: providerMillis}
}

func TestPhase3EInferenceAttemptCursorRejectsWrongScopeAndExpiredResume(t *testing.T) {
	ctx := context.Background()
	module := inferenceservice.NewModule()
	host := &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}}
	if result := module.Init(ctx, host); !result.OK {
		t.Fatal(result.Error)
	}
	fixture := createPhase3EInferenceFixture(ctx, t, module)
	attempt, _, err := module.AdmitInferenceAttempt(ctx, phase3EAttemptInput(fixture, uuid.NewString(), uuid.NewString(), 1, 1_000))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	cursor, err := module.NewInferenceAttemptWatchCursor(fixture.scope, attempt.Sequence, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := module.ValidateInferenceAttemptWatchCursor(inferencemodel.ResourceScope{SpaceID: uuid.NewString()}, cursor, now); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("wrong-scope cursor error=%v", err)
	}
	if err := module.ValidateInferenceAttemptWatchCursor(fixture.scope, cursor, cursor.ExpireTime.Add(time.Nanosecond)); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expired cursor error=%v", err)
	}
}
