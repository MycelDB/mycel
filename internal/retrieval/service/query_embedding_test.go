package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	"github.com/myceldb/mycel/internal/embedding/numerical"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	inferencemodel "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type queryDefinitionReader struct{ value definitionmodel.Version }

func (r queryDefinitionReader) ResolveEmbeddingDefinitionVersion(context.Context, string, string, definitionmodel.VersionID) (definitionmodel.Version, error) {
	return r.value, nil
}

type queryTypeReader struct{ value catalogmodel.EmbeddingType }

func (r queryTypeReader) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return r.value, nil
}

type queryInferenceFake struct {
	mu           sync.Mutex
	profile      inferencemodel.InferenceProfileVersion
	vector       []float64
	allowed      bool
	resolveErr   error
	invokeErr    error
	budgetDenied bool
	attempt      inferencemodel.InferenceAttempt
	resolveHits  int
	invokeHits   int
	started      chan struct{}
	release      chan struct{}
	lastInvoke   inferenceruntime.InvokeRequest
}

func (f *queryInferenceFake) GetInferenceProfileVersion(context.Context, inferencemodel.ResourceScope, string) (inferencemodel.InferenceProfileVersion, error) {
	return f.profile, nil
}

func (f *queryInferenceFake) Resolve(context.Context, inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error) {
	f.mu.Lock()
	f.resolveHits++
	allowed := f.allowed
	resolveErr := f.resolveErr
	f.mu.Unlock()
	return inferenceruntime.ResolveResult{Allowed: allowed}, resolveErr
}

func (f *queryInferenceFake) Invoke(ctx context.Context, request inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error) {
	f.mu.Lock()
	f.invokeHits++
	f.lastInvoke = request
	started, release := f.started, f.release
	vector := append([]float64(nil), f.vector...)
	invokeErr := f.invokeErr
	budgetDenied := f.budgetDenied
	allowed := f.allowed
	attempt := f.attempt
	if attempt.ID == "" {
		attempt.ID = request.ManagedAttemptID
		attempt.State = inferencemodel.InferenceAttemptSucceeded
		attempt.ProviderStartFenced = true
	}
	f.attempt = attempt
	f.mu.Unlock()
	if started != nil {
		select {
		case <-started:
		default:
			close(started)
		}
	}
	if release != nil {
		select {
		case <-ctx.Done():
			return inferenceruntime.InvokeResponse{}, ctx.Err()
		case <-release:
		}
	}
	if !allowed {
		return inferenceruntime.InvokeResponse{Allowed: false, Status: inferencemodel.UsageStatusDenied}, inferenceruntime.ErrDenied
	}
	if budgetDenied {
		f.mu.Lock()
		f.attempt.State = inferencemodel.InferenceAttemptDenied
		f.attempt.ProviderStartFenced = false
		f.attempt.ErrorReason = "request_limit_exhausted"
		f.mu.Unlock()
		return inferenceruntime.InvokeResponse{Allowed: true, Status: inferencemodel.UsageStatusDenied}, errors.New("managed inference budget unavailable")
	}
	if invokeErr != nil {
		return inferenceruntime.InvokeResponse{Allowed: true, Status: inferencemodel.UsageStatusFailed}, invokeErr
	}
	if request.BeforeManagedEmbeddingCompletion != nil {
		if err := request.BeforeManagedEmbeddingCompletion(ctx, vector); err != nil {
			f.mu.Lock()
			f.attempt.State = inferencemodel.InferenceAttemptFailed
			f.attempt.ErrorReason = request.ManagedEmbeddingCompletionFailureReason
			f.mu.Unlock()
			return inferenceruntime.InvokeResponse{Allowed: true, Status: inferencemodel.UsageStatusFailed}, err
		}
	}
	return inferenceruntime.InvokeResponse{Allowed: true, Status: inferencemodel.UsageStatusSucceeded, Embedding: vector}, nil
}

func (f *queryInferenceFake) GetInferenceAttempt(context.Context, inferencemodel.ResourceScope, string) (inferencemodel.InferenceAttempt, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attempt, nil
}

func (f *queryInferenceFake) hits() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resolveHits, f.invokeHits
}

func queryEmbeddingFixture(t *testing.T) (*QueryEmbeddingResolver, *queryInferenceFake, QueryEmbeddingInput, catalogmodel.EmbeddingType) {
	t.Helper()
	scope := indexservice.Scope{SpaceID: uuid.NewString(), DomainID: uuid.NewString()}
	typeItem := catalogmodel.EmbeddingType{
		ID: catalogmodel.EmbeddingTypeID(uuid.NewString()), SpaceID: "openai/text-embedding-3-small/v1", Dimensions: 2, StructuralFingerprint: "type-fingerprint", Lifecycle: catalogmodel.LifecycleActive,
		NumericalContract: catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricCosine, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true},
	}
	definitionID := definitionmodel.VersionID(uuid.NewString())
	profileID := uuid.NewString()
	budgetID := uuid.NewString()
	definition := definitionmodel.Version{
		ID: definitionID, DefinitionID: definitionmodel.ID(uuid.NewString()), SpaceID: scope.SpaceID, DomainID: scope.DomainID,
		EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, ClaimBindingState: catalogmodel.LocalClaimBound,
		QueryInferenceProfileVersionID: profileID, BudgetPolicyVersionID: budgetID, StructuralFingerprint: "definition-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	profile := inferencemodel.InferenceProfileVersion{
		ID: profileID, ProfileID: uuid.NewString(), Scope: inferencemodel.ResourceScope{SpaceID: scope.SpaceID, DomainID: scope.DomainID}, Operation: string(inferencemodel.OperationEmbeddings),
		UsageModes: []inferencemodel.WorkloadMode{inferencemodel.WorkloadRetrieval}, EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint,
		Preprocessing:         inferencemodel.PreprocessingContract{StructuralFingerprint: "preprocessing-fingerprint"},
		Output:                inferencemodel.OutputContract{EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, StructuralFingerprint: "output-fingerprint"},
		BudgetPolicyVersionID: budgetID, StructuralFingerprint: "profile-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	inference := &queryInferenceFake{profile: profile, vector: []float64{1, 0}, allowed: true}
	resolver, err := NewQueryEmbeddingResolver(queryDefinitionReader{value: definition}, queryTypeReader{value: typeItem}, inference)
	if err != nil {
		t.Fatal(err)
	}
	security := retrievalmodel.SecurityBinding{PrincipalID: uuid.NewString(), AuthorizationRevision: "opaque-auth", SecurityPopulationID: indexmodel.SecurityPopulationID(uuid.NewString()), SecurityPopulationVersionID: indexmodel.SecurityPopulationVersionID(uuid.NewString()), MembershipPolicyFingerprint: "population-fingerprint", Class: indexmodel.SecurityPopulationHomogeneous}
	input := QueryEmbeddingInput{Scope: scope, DataRevision: 23, PrincipalID: security.PrincipalID, Security: security, RetrievalRequestID: uuid.NewString(), BudgetContextID: uuid.NewString(), QueryText: "private natural-language input", EmbeddingDefinitionVersionID: definitionID, InferenceProfileVersionID: profileID}
	return resolver, inference, input, typeItem
}

func TestResolveQueryEmbeddingInvokesProviderOnceAndReauthorizesReuse(t *testing.T) {
	resolver, inference, input, typeItem := queryEmbeddingFixture(t)
	execution := resolver.NewExecution()
	first, err := execution.ResolveQueryEmbedding(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	second, err := execution.ResolveQueryEmbedding(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	resolveHits, invokeHits := inference.hits()
	if invokeHits != 1 || resolveHits != 1 {
		t.Fatalf("authorization/provider hits = (%d,%d), want (1,1)", resolveHits, invokeHits)
	}
	if !first.ProviderInvoked || first.Reused || second.ProviderInvoked || !second.Reused || first.InferenceAttemptID == "" || second.InferenceAttemptID != first.InferenceAttemptID {
		t.Fatalf("query embedding reuse flags first_invoked=%v first_reused=%v second_invoked=%v second_reused=%v attempt_match=%v", first.ProviderInvoked, first.Reused, second.ProviderInvoked, second.Reused, second.InferenceAttemptID == first.InferenceAttemptID)
	}
	if !bytesEqual(first.VectorFloat32LE, second.VectorFloat32LE) {
		t.Fatal("reused query vector changed")
	}
	if _, err := numerical.DecodeAndValidate(typeItem, first.VectorFloat32LE); err != nil {
		t.Fatalf("resolved vector is not exact Float32: %v", err)
	}
	if inference.lastInvoke.Resolve.ManagedWorkloadMode != inferencemodel.WorkloadRetrieval || inference.lastInvoke.ManagedUsageMode != inferencemodel.WorkloadRetrieval || inference.lastInvoke.ManagedProfileVersionID != input.InferenceProfileVersionID || inference.lastInvoke.ManagedEmbeddingCompletionFailureReason != "invalid_provider_response" {
		t.Fatalf("managed invoke contract workload=%q resolve_workload=%q profile_match=%v failure_reason=%q", inference.lastInvoke.ManagedUsageMode, inference.lastInvoke.Resolve.ManagedWorkloadMode, inference.lastInvoke.ManagedProfileVersionID == input.InferenceProfileVersionID, inference.lastInvoke.ManagedEmbeddingCompletionFailureReason)
	}
}

func TestResolveQueryEmbeddingConcurrentPathsShareOneProviderAttempt(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.started = make(chan struct{})
	inference.release = make(chan struct{})
	execution := resolver.NewExecution()
	results := make(chan error, 2)
	go func() { _, err := execution.ResolveQueryEmbedding(context.Background(), input); results <- err }()
	<-inference.started
	go func() { _, err := execution.ResolveQueryEmbedding(context.Background(), input); results <- err }()
	deadline := time.After(time.Second)
	for {
		resolveHits, invokeHits := inference.hits()
		if resolveHits == 1 && invokeHits == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("concurrent hits = (%d,%d)", resolveHits, invokeHits)
		case <-time.After(time.Millisecond):
		}
	}
	close(inference.release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	_, invokeHits := inference.hits()
	if invokeHits != 1 {
		t.Fatalf("provider hits = %d, want 1", invokeHits)
	}
}

func TestResolveTypedQueryVectorNeverTouchesInference(t *testing.T) {
	resolver, inference, input, typeItem := queryEmbeddingFixture(t)
	input.QueryText = ""
	input.EmbeddingDefinitionVersionID = ""
	input.InferenceProfileVersionID = ""
	input.RetrievalRequestID = ""
	input.BudgetContextID = ""
	input.EmbeddingTypeID = string(typeItem.ID)
	input.TypedVectorFloat32LE, _ = numerical.EncodeFloat64([]float64{1, 0})
	result, err := resolver.NewExecution().ResolveQueryEmbedding(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	resolveHits, invokeHits := inference.hits()
	if resolveHits != 0 || invokeHits != 0 || result.ProviderInvoked || result.Reused {
		t.Fatalf("typed vector touched inference: resolve=%d invoke=%d provider_invoked=%v reused=%v", resolveHits, invokeHits, result.ProviderInvoked, result.Reused)
	}
}

func TestResolveManagedQueryContractAcceptsGlobalTypeAndPreservesTenantScope(t *testing.T) {
	resolver, _, input, typeItem := queryEmbeddingFixture(t)
	contract, err := resolver.ResolveManagedQueryContract(context.Background(), input.Scope, input.EmbeddingDefinitionVersionID, input.InferenceProfileVersionID)
	if err != nil {
		t.Fatal(err)
	}
	if contract.Type.ID != typeItem.ID || contract.Type.SpaceID != "openai/text-embedding-3-small/v1" {
		t.Fatalf("resolved embedding type = %+v", contract.Type)
	}

	foreignScope := input.Scope
	foreignScope.SpaceID = uuid.NewString()
	_, err = resolver.ResolveManagedQueryContract(context.Background(), foreignScope, input.EmbeddingDefinitionVersionID, input.InferenceProfileVersionID)
	assertReason(t, err, retrievalmodel.ReasonEmbeddingTypeIncompatible)
}

func TestResolveQueryEmbeddingRejectsSecurityChangeWithoutSecondProvider(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	execution := resolver.NewExecution()
	if _, err := execution.ResolveQueryEmbedding(context.Background(), input); err != nil {
		t.Fatal(err)
	}
	changed := input
	changed.Security.AuthorizationRevision = "opaque-auth-2"
	_, err := execution.ResolveQueryEmbedding(context.Background(), changed)
	assertReason(t, err, retrievalmodel.ReasonAuthorizationChanged)
	_, invokeHits := inference.hits()
	if invokeHits != 1 {
		t.Fatalf("provider hits after security change = %d", invokeHits)
	}
}

func TestResolveQueryEmbeddingFailsClosedOnInvalidProviderVector(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.vector = []float64{0, 0}
	_, err := resolver.NewExecution().ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, err, retrievalmodel.ReasonInferenceRouteIncompatible)
	if inference.attempt.State != inferencemodel.InferenceAttemptFailed || inference.attempt.ErrorReason != "invalid_provider_response" {
		t.Fatalf("failed attempt state=%q reason=%q", inference.attempt.State, inference.attempt.ErrorReason)
	}
}

func TestResolveQueryEmbeddingMapsBudgetDenialWithoutProviderVector(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.budgetDenied = true
	_, err := resolver.NewExecution().ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, err, retrievalmodel.ReasonInferenceBudgetExhausted)
	if inference.attempt.State != inferencemodel.InferenceAttemptDenied || inference.attempt.ProviderStartFenced {
		t.Fatalf("budget-denied attempt state=%q provider_started=%v", inference.attempt.State, inference.attempt.ProviderStartFenced)
	}
}

func TestResolveQueryEmbeddingDoesNotMisclassifyResolveFailureAsDenial(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.resolveErr = errors.New("control-plane read unavailable")
	execution := resolver.NewExecution()
	entry := &queryEmbeddingEntry{done: make(chan struct{}), result: QueryEmbeddingResult{VectorFloat32LE: []byte{1}}}
	close(entry.done)
	plan, err := resolver.planManagedQueryEmbedding(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	execution.entries[plan.reuseKey] = entry
	_, err = execution.ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, err, retrievalmodel.ReasonInferenceProviderUnavailable)
}

func TestResolveQueryEmbeddingMapsProviderRateLimit(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.invokeErr = errors.New("provider rate limited")
	inference.attempt = inferencemodel.InferenceAttempt{ID: uuid.NewString(), State: inferencemodel.InferenceAttemptFailed, ProviderStartFenced: true, ErrorReason: "provider_rate_limited"}
	_, err := resolver.NewExecution().ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, err, retrievalmodel.ReasonInferenceProviderRateLimited)
}

func TestResolveQueryEmbeddingDeadlineBeforeProviderMapsTimeout(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.invokeErr = context.DeadlineExceeded
	inference.attempt = inferencemodel.InferenceAttempt{ID: uuid.NewString(), State: inferencemodel.InferenceAttemptCancelled, ProviderStartFenced: false}
	_, err := resolver.NewExecution().ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, err, retrievalmodel.ReasonInferenceProviderTimeout)
}

func TestResolveQueryEmbeddingAmbiguityNeverRepeatsProvider(t *testing.T) {
	resolver, inference, input, _ := queryEmbeddingFixture(t)
	inference.invokeErr = errors.New("provider connection ended after request write")
	inference.attempt = inferencemodel.InferenceAttempt{ID: uuid.NewString(), State: inferencemodel.InferenceAttemptProviderStarted, ProviderStartFenced: true}
	execution := resolver.NewExecution()
	_, firstErr := execution.ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, firstErr, retrievalmodel.ReasonInferenceProviderOutcomeAmbiguous)
	_, secondErr := execution.ResolveQueryEmbedding(context.Background(), input)
	assertReason(t, secondErr, retrievalmodel.ReasonInferenceProviderOutcomeAmbiguous)
	_, invokeHits := inference.hits()
	if invokeHits != 1 {
		t.Fatalf("ambiguous provider hits = %d, want 1", invokeHits)
	}
}

func bytesEqual(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
