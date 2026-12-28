package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	"github.com/myceldb/mycel/internal/embedding/numerical"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	inferencemodel "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

const maximumQueryTextBytes = 1 << 20

var queryEmbeddingAttemptNamespace = uuid.MustParse("c98713fe-a026-53d4-bbc3-59bf6bb35a7f")

type QueryEmbeddingDefinitionReader interface {
	ResolveEmbeddingDefinitionVersion(context.Context, string, string, definitionmodel.VersionID) (definitionmodel.Version, error)
}

type QueryEmbeddingInference interface {
	GetInferenceProfileVersion(context.Context, inferencemodel.ResourceScope, string) (inferencemodel.InferenceProfileVersion, error)
	Resolve(context.Context, inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error)
	Invoke(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error)
}

type QueryEmbeddingAttemptReader interface {
	GetInferenceAttempt(context.Context, inferencemodel.ResourceScope, string) (inferencemodel.InferenceAttempt, error)
}

type QueryEmbeddingResolver struct {
	definitions QueryEmbeddingDefinitionReader
	types       EmbeddingTypeReader
	inference   QueryEmbeddingInference
}

func NewQueryEmbeddingResolver(definitions QueryEmbeddingDefinitionReader, types EmbeddingTypeReader, inference QueryEmbeddingInference) (*QueryEmbeddingResolver, error) {
	if definitions == nil || types == nil || inference == nil {
		return nil, errors.New("query embedding resolver: definitions, embedding types, and inference are required")
	}
	return &QueryEmbeddingResolver{definitions: definitions, types: types, inference: inference}, nil
}

type QueryEmbeddingInput struct {
	Scope                        indexservice.Scope
	DataRevision                 uint64
	PrincipalID                  string
	OnBehalfOfPrincipalID        string
	Security                     retrievalmodel.SecurityBinding
	RetrievalRequestID           string
	BudgetContextID              string
	QueryText                    string
	TypedVectorFloat32LE         []byte
	EmbeddingTypeID              string
	EmbeddingDefinitionVersionID definitionmodel.VersionID
	InferenceProfileVersionID    string
}

type QueryEmbeddingResult struct {
	EmbeddingType              catalogmodel.EmbeddingType
	VectorFloat32LE            []byte
	EmbeddingDefinitionVersion definitionmodel.VersionID
	InferenceProfileVersionID  string
	InferenceAttemptID         string
	ProviderInvoked            bool
	Reused                     bool
}

type queryEmbeddingExecutionBinding struct {
	Scope        indexservice.Scope
	DataRevision uint64
	Security     retrievalmodel.SecurityBinding
}

type queryEmbeddingEntry struct {
	done   chan struct{}
	result QueryEmbeddingResult
	err    error
}

// QueryEmbeddingExecution owns execution-local query-vector reuse. It is not a
// process cache: entries are discarded with the execution and never cross a
// principal, security revision, snapshot execution, or budget context.
type QueryEmbeddingExecution struct {
	resolver *QueryEmbeddingResolver
	mu       sync.Mutex
	binding  *queryEmbeddingExecutionBinding
	entries  map[string]*queryEmbeddingEntry
}

func (r *QueryEmbeddingResolver) NewExecution() *QueryEmbeddingExecution {
	return &QueryEmbeddingExecution{resolver: r, entries: map[string]*queryEmbeddingEntry{}}
}

// ResolveQueryEmbedding validates a caller-supplied typed vector without any
// inference access, or invokes one exact managed profile version for text. Text
// and raw vectors are never included in returned errors or durable evidence.
func (e *QueryEmbeddingExecution) ResolveQueryEmbedding(ctx context.Context, input QueryEmbeddingInput) (QueryEmbeddingResult, error) {
	ctx = inferenceruntime.WithManagedQueryContext(ctx)
	if e == nil || e.resolver == nil {
		return QueryEmbeddingResult{}, errors.New("resolve query embedding: execution is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return QueryEmbeddingResult{}, err
	}
	if err := validateQueryEmbeddingInput(input); err != nil {
		return QueryEmbeddingResult{}, err
	}
	if err := e.bind(input); err != nil {
		return QueryEmbeddingResult{}, err
	}
	if len(input.TypedVectorFloat32LE) != 0 {
		return e.resolver.resolveTypedQueryVector(ctx, input)
	}
	plan, err := e.resolver.planManagedQueryEmbedding(ctx, input)
	if err != nil {
		return QueryEmbeddingResult{}, err
	}

	e.mu.Lock()
	if entry := e.entries[plan.reuseKey]; entry != nil {
		e.mu.Unlock()
		if err := e.resolver.authorizeQueryEmbedding(ctx, plan); err != nil {
			return QueryEmbeddingResult{}, err
		}
		select {
		case <-ctx.Done():
			return QueryEmbeddingResult{}, ctx.Err()
		case <-entry.done:
		}
		result := cloneQueryEmbeddingResult(entry.result)
		result.Reused = entry.err == nil
		result.ProviderInvoked = false
		return result, entry.err
	}
	entry := &queryEmbeddingEntry{done: make(chan struct{})}
	e.entries[plan.reuseKey] = entry
	e.mu.Unlock()

	result, invokeErr := e.resolver.invokeQueryEmbedding(ctx, plan)
	e.mu.Lock()
	entry.result = cloneQueryEmbeddingResult(result)
	entry.err = invokeErr
	close(entry.done)
	e.mu.Unlock()
	return result, invokeErr
}

func (e *QueryEmbeddingExecution) bind(input QueryEmbeddingInput) error {
	binding := queryEmbeddingExecutionBinding{Scope: input.Scope, DataRevision: input.DataRevision, Security: input.Security}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.binding == nil {
		copy := binding
		e.binding = &copy
		return nil
	}
	if e.binding.Scope != binding.Scope || e.binding.DataRevision != binding.DataRevision || !sameQueryEmbeddingSecurity(e.binding.Security, binding.Security) {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "resolve query embedding", "the execution security binding changed", nil)
	}
	return nil
}

func validateQueryEmbeddingInput(input QueryEmbeddingInput) error {
	if strings.TrimSpace(input.Scope.SpaceID) == "" || strings.TrimSpace(input.Scope.DomainID) == "" || input.DataRevision == 0 {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "space, domain, and data revision are required", nil)
	}
	if err := input.Security.Validate(); err != nil {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "a complete security binding is required", err)
	}
	if strings.TrimSpace(input.PrincipalID) == "" || strings.TrimSpace(input.PrincipalID) != strings.TrimSpace(input.Security.PrincipalID) {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "principal does not match the security binding", nil)
	}
	hasText := strings.TrimSpace(input.QueryText) != ""
	hasVector := len(input.TypedVectorFloat32LE) != 0
	if hasText == hasVector {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "exactly one text or typed-vector input is required", nil)
	}
	if hasText {
		if !utf8.ValidString(input.QueryText) || len(input.QueryText) > maximumQueryTextBytes {
			return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "query text is invalid or exceeds the accepted bound", nil)
		}
		if input.EmbeddingDefinitionVersionID == "" || strings.TrimSpace(input.InferenceProfileVersionID) == "" || strings.TrimSpace(input.RetrievalRequestID) == "" || strings.TrimSpace(input.BudgetContextID) == "" {
			return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "definition, profile, request, and budget context are required for text input", nil)
		}
		if strings.TrimSpace(input.EmbeddingTypeID) != "" {
			return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "text input derives its embedding type from the pinned definition", nil)
		}
		return nil
	}
	if strings.TrimSpace(input.EmbeddingTypeID) == "" {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "typed vector requires an embedding type", nil)
	}
	if strings.TrimSpace(input.QueryText) != "" || input.EmbeddingDefinitionVersionID != "" || strings.TrimSpace(input.InferenceProfileVersionID) != "" {
		return retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve query embedding", "typed vector must not select an inference definition or profile", nil)
	}
	return nil
}

func (r *QueryEmbeddingResolver) resolveTypedQueryVector(ctx context.Context, input QueryEmbeddingInput) (QueryEmbeddingResult, error) {
	typeItem, err := r.types.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(strings.TrimSpace(input.EmbeddingTypeID)))
	if err != nil {
		return QueryEmbeddingResult{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve typed query vector", "embedding type is unavailable", err)
	}
	if typeItem.SpaceID != input.Scope.SpaceID || (typeItem.Lifecycle != catalogmodel.LifecycleActive && typeItem.Lifecycle != catalogmodel.LifecycleDeprecated) || strings.TrimSpace(typeItem.StructuralFingerprint) == "" {
		return QueryEmbeddingResult{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve typed query vector", "embedding type is unavailable in the selected scope", nil)
	}
	if _, err := numerical.DecodeAndValidate(typeItem, input.TypedVectorFloat32LE); err != nil {
		return QueryEmbeddingResult{}, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve typed query vector", "typed query vector violates the immutable numerical contract", err)
	}
	return QueryEmbeddingResult{EmbeddingType: typeItem, VectorFloat32LE: append([]byte(nil), input.TypedVectorFloat32LE...)}, nil
}

type ManagedQueryEmbeddingContract struct {
	Definition definitionmodel.Version
	Profile    inferencemodel.InferenceProfileVersion
	Type       catalogmodel.EmbeddingType
}

// ResolveDefaultManagedQueryContract resolves the immutable query-inference
// profile pinned by an embedding-definition version. It is used by structural
// index-bound query languages that select the definition through the index
// membership rather than repeating a profile identity in query text.
func (r *QueryEmbeddingResolver) ResolveDefaultManagedQueryContract(ctx context.Context, scope indexservice.Scope, definitionVersionID definitionmodel.VersionID) (ManagedQueryEmbeddingContract, error) {
	if r == nil || r.definitions == nil {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceRouteIncompatible, "resolve managed query contract", "query embedding resolver is unavailable", nil)
	}
	definition, err := r.definitions.ResolveEmbeddingDefinitionVersion(ctx, scope.SpaceID, scope.DomainID, definitionVersionID)
	if err != nil {
		return ManagedQueryEmbeddingContract{}, err
	}
	profileID := strings.TrimSpace(definition.QueryInferenceProfileVersionID)
	if profileID == "" {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceRouteIncompatible, "resolve managed query contract", "embedding definition has no immutable query inference profile", nil)
	}
	return r.ResolveManagedQueryContract(ctx, scope, definitionVersionID, profileID)
}

type managedQueryEmbeddingPlan struct {
	input      QueryEmbeddingInput
	definition definitionmodel.Version
	profile    inferencemodel.InferenceProfileVersion
	typeItem   catalogmodel.EmbeddingType
	reuseKey   string
	attemptID  string
	resolve    inferenceruntime.ResolveRequest
}

// ResolveManagedQueryContract resolves immutable definition, profile, and type
// evidence without authorization reservation, budget effects, provider access,
// or attempt creation.
func (r *QueryEmbeddingResolver) ResolveManagedQueryContract(ctx context.Context, scope indexservice.Scope, definitionID definitionmodel.VersionID, profileID string) (ManagedQueryEmbeddingContract, error) {
	ctx = inferenceruntime.WithManagedQueryContext(ctx)
	definition, err := r.definitions.ResolveEmbeddingDefinitionVersion(ctx, scope.SpaceID, scope.DomainID, definitionID)
	if err != nil {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve query embedding definition", "embedding definition version is unavailable", err)
	}
	if definition.ID != definitionID || definition.SpaceID != scope.SpaceID || definition.DomainID != scope.DomainID || definition.Readiness != catalogmodel.ReadinessReady || definition.ClaimBindingState != catalogmodel.LocalClaimBound || (definition.Lifecycle != catalogmodel.LifecycleActive && definition.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve query embedding definition", "embedding definition version is unavailable", nil)
	}
	profileID = strings.TrimSpace(profileID)
	if strings.TrimSpace(definition.QueryInferenceProfileVersionID) == "" || profileID != strings.TrimSpace(definition.QueryInferenceProfileVersionID) {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceRouteIncompatible, "resolve query embedding profile", "profile does not match the pinned definition contract", nil)
	}
	typeItem, err := r.types.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(definition.EmbeddingTypeID))
	if err != nil {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve query embedding type", "embedding type is unavailable", err)
	}
	if typeItem.ID != catalogmodel.EmbeddingTypeID(definition.EmbeddingTypeID) || typeItem.SpaceID != scope.SpaceID || typeItem.StructuralFingerprint != definition.EmbeddingTypeFingerprint || (typeItem.Lifecycle != catalogmodel.LifecycleActive && typeItem.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve query embedding type", "embedding type does not match the pinned definition", nil)
	}
	if err := numerical.ValidateContract(typeItem); err != nil {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonEmbeddingTypeIncompatible, "resolve query embedding type", "embedding type numerical contract is invalid", err)
	}
	inferenceScope := inferencemodel.ResourceScope{SpaceID: scope.SpaceID, DomainID: scope.DomainID}
	profile, err := r.inference.GetInferenceProfileVersion(ctx, inferenceScope, profileID)
	if err != nil {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceRouteIncompatible, "resolve query embedding profile", "inference profile is unavailable", err)
	}
	if profile.ID != profileID || profile.Scope != inferenceScope || profile.Operation != string(inferencemodel.OperationEmbeddings) || !queryEmbeddingWorkloadAllowed(profile.UsageModes) || profile.Readiness != catalogmodel.ReadinessReady || (profile.Lifecycle != catalogmodel.LifecycleActive && profile.Lifecycle != catalogmodel.LifecycleDeprecated) || profile.EmbeddingTypeID != definition.EmbeddingTypeID || profile.EmbeddingTypeFingerprint != definition.EmbeddingTypeFingerprint || profile.Output.EmbeddingTypeID != definition.EmbeddingTypeID || profile.Output.EmbeddingTypeFingerprint != definition.EmbeddingTypeFingerprint || (definition.BudgetPolicyVersionID != "" && profile.BudgetPolicyVersionID != definition.BudgetPolicyVersionID) {
		return ManagedQueryEmbeddingContract{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceRouteIncompatible, "resolve query embedding profile", "profile is incompatible with the pinned definition and type", nil)
	}
	return ManagedQueryEmbeddingContract{Definition: definition, Profile: profile, Type: typeItem}, nil
}

func (r *QueryEmbeddingResolver) planManagedQueryEmbedding(ctx context.Context, input QueryEmbeddingInput) (managedQueryEmbeddingPlan, error) {
	contract, err := r.ResolveManagedQueryContract(ctx, input.Scope, input.EmbeddingDefinitionVersionID, input.InferenceProfileVersionID)
	if err != nil {
		return managedQueryEmbeddingPlan{}, err
	}
	definition, profile, typeItem := contract.Definition, contract.Profile, contract.Type
	reuseKey, err := managedQueryEmbeddingReuseKey(input, definition, profile, typeItem)
	if err != nil {
		return managedQueryEmbeddingPlan{}, err
	}
	attemptID := uuid.NewSHA1(queryEmbeddingAttemptNamespace, []byte(reuseKey)).String()
	resolve := inferenceruntime.ResolveRequest{
		SpaceID: input.Scope.SpaceID, DomainID: input.Scope.DomainID, SemanticRuleID: string(definition.ID),
		InvocationID: queryEmbeddingBudgetContextID(input.BudgetContextID), Operation: inferencemodel.OperationEmbeddings,
		UsageMode: inferencemodel.UsageModeSemantic, ProfileRef: profile.ID,
		ActorPrincipalID: strings.TrimSpace(input.PrincipalID), OnBehalfOfPrincipalID: strings.TrimSpace(input.OnBehalfOfPrincipalID),
		ManagedWorkloadMode: inferencemodel.WorkloadRetrieval,
	}
	return managedQueryEmbeddingPlan{input: input, definition: definition, profile: profile, typeItem: typeItem, reuseKey: reuseKey, attemptID: attemptID, resolve: resolve}, nil
}

func (r *QueryEmbeddingResolver) authorizeQueryEmbedding(ctx context.Context, plan managedQueryEmbeddingPlan) error {
	resolved, err := r.inference.Resolve(ctx, plan.resolve)
	if err != nil {
		return queryEmbeddingFailure("authorize query embedding", plan, inferenceruntime.InvokeResponse{}, err, inferencemodel.InferenceAttempt{})
	}
	if !resolved.Allowed {
		return retrievalmodel.NewError(retrievalmodel.ReasonInferenceDenied, "authorize query embedding", "managed query embedding is not authorized", inferenceruntime.ErrDenied)
	}
	return nil
}

func (r *QueryEmbeddingResolver) invokeQueryEmbedding(ctx context.Context, plan managedQueryEmbeddingPlan) (QueryEmbeddingResult, error) {
	var vector []byte
	response, err := r.inference.Invoke(ctx, inferenceruntime.InvokeRequest{
		Resolve: plan.resolve, Input: plan.input.QueryText, RequestID: strings.TrimSpace(plan.input.RetrievalRequestID), BatchItems: 1,
		ManagedProfileVersionID: plan.profile.ID, ManagedAttemptID: plan.attemptID, ManagedUsageMode: inferencemodel.WorkloadRetrieval,
		ManagedEmbeddingCompletionFailureReason: "invalid_provider_response",
		BeforeManagedEmbeddingCompletion: func(_ context.Context, values []float64) error {
			raw, encodeErr := numerical.EncodeFloat64(values)
			if encodeErr != nil {
				return encodeErr
			}
			if _, validateErr := numerical.DecodeAndValidate(plan.typeItem, raw); validateErr != nil {
				return validateErr
			}
			vector = raw
			return nil
		},
	})
	if err != nil {
		var attempt inferencemodel.InferenceAttempt
		if reader, ok := r.inference.(QueryEmbeddingAttemptReader); ok {
			attempt, _ = reader.GetInferenceAttempt(context.WithoutCancel(ctx), plan.profile.Scope, plan.attemptID)
		}
		return QueryEmbeddingResult{EmbeddingType: plan.typeItem, EmbeddingDefinitionVersion: plan.definition.ID, InferenceProfileVersionID: plan.profile.ID, InferenceAttemptID: plan.attemptID, ProviderInvoked: attempt.ProviderStartFenced}, queryEmbeddingFailure("invoke query embedding", plan, response, err, attempt)
	}
	if len(vector) == 0 || response.Status != inferencemodel.UsageStatusSucceeded {
		return QueryEmbeddingResult{}, retrievalmodel.NewError(retrievalmodel.ReasonInferenceProviderUnavailable, "invoke query embedding", "managed query embedding completed without an exact vector", nil)
	}
	return QueryEmbeddingResult{EmbeddingType: plan.typeItem, VectorFloat32LE: vector, EmbeddingDefinitionVersion: plan.definition.ID, InferenceProfileVersionID: plan.profile.ID, InferenceAttemptID: plan.attemptID, ProviderInvoked: true}, nil
}

func queryEmbeddingFailure(operation string, plan managedQueryEmbeddingPlan, response inferenceruntime.InvokeResponse, err error, attempt inferencemodel.InferenceAttempt) error {
	reason := retrievalmodel.ReasonInferenceProviderUnavailable
	message := "managed query embedding provider execution failed"
	switch {
	case attempt.State == inferencemodel.InferenceAttemptProviderStarted || attempt.State == inferencemodel.InferenceAttemptAmbiguous || attempt.State == inferencemodel.InferenceAttemptSucceeded:
		reason, message = retrievalmodel.ReasonInferenceProviderOutcomeAmbiguous, "managed query embedding provider outcome cannot be repeated safely"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), attempt.State == inferencemodel.InferenceAttemptCancelled:
		reason, message = retrievalmodel.ReasonInferenceProviderTimeout, "managed query embedding deadline or cancellation was reached"
	case errors.Is(err, inferenceruntime.ErrDenied) || attempt.ErrorReason == "authorization_revoked" || (response.Status == inferencemodel.UsageStatusDenied && !response.Allowed):
		reason, message = retrievalmodel.ReasonInferenceDenied, "managed query embedding is not authorized"
	case response.Status == inferencemodel.UsageStatusDenied && response.Allowed:
		reason, message = retrievalmodel.ReasonInferenceBudgetExhausted, "managed query embedding budget is unavailable"
	case attempt.State == inferencemodel.InferenceAttemptDenied && managedQueryEmbeddingBudgetDenial(attempt.ErrorReason):
		reason, message = retrievalmodel.ReasonInferenceBudgetExhausted, "managed query embedding budget is unavailable"
	case attempt.ErrorReason == "provider_rate_limited":
		reason, message = retrievalmodel.ReasonInferenceProviderRateLimited, "managed query embedding provider rate limit was reached"
	case attempt.ErrorReason == "invalid_provider_response" || attempt.ErrorReason == "route_contract_unavailable":
		reason, message = retrievalmodel.ReasonInferenceRouteIncompatible, "managed query embedding response or route is incompatible"
	}
	return retrievalmodel.NewError(reason, operation, message, err)
}

func managedQueryEmbeddingBudgetDenial(reason string) bool {
	reason = strings.TrimSpace(reason)
	return strings.Contains(reason, "budget") || strings.Contains(reason, "limit_exhausted") || strings.Contains(reason, "reservation") || strings.Contains(reason, "price_definition") || strings.Contains(reason, "cost_")
}

func managedQueryEmbeddingReuseKey(input QueryEmbeddingInput, definition definitionmodel.Version, profile inferencemodel.InferenceProfileVersion, typeItem catalogmodel.EmbeddingType) (string, error) {
	textDigest := sha256.Sum256([]byte(input.QueryText))
	material := struct {
		Scope                       indexservice.Scope
		DataRevision                uint64
		PrincipalID                 string
		OnBehalfOfPrincipalID       string
		AuthSessionID               string
		AuthorizationRevision       string
		SecurityPopulationID        string
		SecurityPopulationVersionID string
		MembershipPolicyFingerprint string
		SecurityClass               string
		RetrievalRequestID          string
		BudgetContextID             string
		QueryTextSHA256             string
		DefinitionVersionID         string
		DefinitionFingerprint       string
		EmbeddingTypeID             string
		EmbeddingTypeFingerprint    string
		InferenceProfileVersionID   string
		InferenceProfileFingerprint string
		PreprocessingFingerprint    string
		OutputFingerprint           string
		BudgetPolicyVersionID       string
	}{
		Scope: input.Scope, DataRevision: input.DataRevision, PrincipalID: strings.TrimSpace(input.PrincipalID), OnBehalfOfPrincipalID: strings.TrimSpace(input.OnBehalfOfPrincipalID),
		AuthSessionID: strings.TrimSpace(input.Security.AuthSessionID), AuthorizationRevision: input.Security.AuthorizationRevision, SecurityPopulationID: string(input.Security.SecurityPopulationID),
		SecurityPopulationVersionID: string(input.Security.SecurityPopulationVersionID), MembershipPolicyFingerprint: input.Security.MembershipPolicyFingerprint,
		SecurityClass: string(input.Security.Class), RetrievalRequestID: strings.TrimSpace(input.RetrievalRequestID), BudgetContextID: strings.TrimSpace(input.BudgetContextID),
		QueryTextSHA256: hex.EncodeToString(textDigest[:]), DefinitionVersionID: string(definition.ID), DefinitionFingerprint: definition.StructuralFingerprint,
		EmbeddingTypeID: string(typeItem.ID), EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, InferenceProfileVersionID: profile.ID,
		InferenceProfileFingerprint: profile.StructuralFingerprint, PreprocessingFingerprint: profile.Preprocessing.StructuralFingerprint,
		OutputFingerprint: profile.Output.StructuralFingerprint, BudgetPolicyVersionID: profile.BudgetPolicyVersionID,
	}
	raw, err := json.Marshal(material)
	if err != nil {
		return "", fmt.Errorf("build query embedding reuse identity: %w", err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func queryEmbeddingBudgetContextID(value string) string {
	value = strings.TrimSpace(value)
	if parsed, err := uuid.Parse(value); err == nil {
		return parsed.String()
	}
	return uuid.NewSHA1(queryEmbeddingAttemptNamespace, []byte("budget-context\x00"+value)).String()
}

func queryEmbeddingWorkloadAllowed(values []inferencemodel.WorkloadMode) bool {
	for _, value := range values {
		if value == inferencemodel.WorkloadRetrieval {
			return true
		}
	}
	return false
}

func sameQueryEmbeddingSecurity(left, right retrievalmodel.SecurityBinding) bool {
	return strings.TrimSpace(left.PrincipalID) == strings.TrimSpace(right.PrincipalID) &&
		strings.TrimSpace(left.AuthSessionID) == strings.TrimSpace(right.AuthSessionID) &&
		strings.TrimSpace(left.SpaceID) == strings.TrimSpace(right.SpaceID) &&
		strings.TrimSpace(left.DomainID) == strings.TrimSpace(right.DomainID) &&
		left.AuthorizationRevision == right.AuthorizationRevision &&
		left.SecurityPopulationID == right.SecurityPopulationID &&
		left.SecurityPopulationVersionID == right.SecurityPopulationVersionID &&
		left.MembershipPolicyFingerprint == right.MembershipPolicyFingerprint && left.Class == right.Class
}

func cloneQueryEmbeddingResult(value QueryEmbeddingResult) QueryEmbeddingResult {
	value.VectorFloat32LE = append([]byte(nil), value.VectorFloat32LE...)
	return value
}
