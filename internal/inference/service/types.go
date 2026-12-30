package service

import (
	"context"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	inferencestorage "github.com/myceldb/mycel/internal/inference/storage"
)

const ModuleName = "inference"

type AuthorizationRevisionSource interface {
	GlobalAuthorizationRevision(ctx context.Context) (uint64, error)
	SpaceAuthorizationRevision(ctx context.Context, spaceID string) (uint64, error)
}

type PrincipalStatusChecker interface {
	IsPrincipalActive(ctx context.Context, principalID string) (bool, error)
}

type EmbeddingTypeResolver interface {
	GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error)
}

type ObservabilityObserver interface {
	ObserveInferenceAttempt(mode, outcome string)
	ObserveProviderRequest(operation, outcome string)
}

// ManagedQueryForwarder executes managed-inference control-plane operations on
// the System leader. Embedding invocations with local durable-completion
// callbacks use a deferred attempt receipt and finalize it only after the
// originating node reports the callback outcome.
type ManagedQueryForwarder interface {
	ForwardManagedQueryProfile(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceProfileVersion, error)
	ForwardManagedQueryResolve(context.Context, inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error)
	ForwardManagedQueryInvoke(context.Context, inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error)
	ForwardManagedQueryEmbeddingCompletion(context.Context, inferenceruntime.ManagedEmbeddingCompletionRequest) (domaininference.InferenceAttempt, domaininference.UsageEvent, error)
	ForwardManagedQueryAttempt(context.Context, domaininference.ResourceScope, string) (domaininference.InferenceAttempt, error)
}

type Manager interface {
	GlobalManager() inferencestorage.GlobalManager
	SpaceManager(ctx context.Context, spaceID string) (inferencestorage.SpaceManager, error)
	UsageLedger() inferencestorage.UsageLedger
	RequireLocalWriteAllowed() error
	RequireBudgetWriteAllowed() error
	EnsureLinearizableBudgetRead(ctx context.Context) error
	Resolve(ctx context.Context, req inferenceruntime.ResolveRequest) (inferenceruntime.ResolveResult, error)
	Invoke(ctx context.Context, req inferenceruntime.InvokeRequest) (inferenceruntime.InvokeResponse, error)
	ValidateSemanticBudgetScope(ctx context.Context, req inferenceruntime.SemanticBudgetScopeRequest) error
	EnsureSemanticBudgetScope(ctx context.Context, req inferenceruntime.SemanticBudgetScopeRequest) (domaininference.BudgetScope, error)
	CurrentSemanticBudgetScope(ctx context.Context, spaceID, semanticRuleID, embeddingBindingKey string) (domaininference.BudgetScope, error)
	GetBudgetScope(ctx context.Context, id domaininference.BudgetScopeID) (domaininference.BudgetScope, error)
	ListBudgetScopes(ctx context.Context) ([]domaininference.BudgetScope, error)
}
