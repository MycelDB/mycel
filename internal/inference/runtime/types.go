package runtime

import (
	"context"
	"errors"
	"time"

	domaininference "github.com/myceldb/mycel/internal/inference/model"
)

// ErrDenied indicates that inference policy rejected an invocation.
var ErrDenied = errors.New("inference request denied")

type managedQueryContextKey struct{}
type forwardedControlPlaneReadContextKey struct{}

// WithManagedQueryContext marks the control-plane calls made by a semantic
// query. Replica graph leaders may use this marker to forward the managed
// inference portion to the System leader without changing ordinary inference
// behavior.
func WithManagedQueryContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, managedQueryContextKey{}, true)
}

func IsManagedQueryContext(ctx context.Context) bool {
	value, _ := ctx.Value(managedQueryContextKey{}).(bool)
	return value
}

// WithForwardedControlPlaneReadContext marks a backend-dispatched read. The
// System leader must execute it locally; if leadership changed, the read fails
// closed instead of creating a forwarding chain.
func WithForwardedControlPlaneReadContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, forwardedControlPlaneReadContextKey{}, true)
}

func IsForwardedControlPlaneReadContext(ctx context.Context) bool {
	value, _ := ctx.Value(forwardedControlPlaneReadContextKey{}).(bool)
	return value
}

// ResolveRequest describes the runtime context used to select an inference
// capability, credential, and policy decision.
type ResolveRequest struct {
	SpaceID               string
	DomainID              string
	SemanticRuleID        string
	EmbeddingBindingKey   string
	SemanticIndexID       string
	ProcedureID           string
	ProcedureVersion      int
	BindingID             string
	BindingVersion        int
	InvocationID          string
	RunID                 string
	NodeID                string
	NodeAncestorIDs       []string
	Operation             domaininference.Operation
	UsageMode             domaininference.UsageMode
	ProfileRef            string
	ProfileID             domaininference.ProfileID
	CapabilityRef         string
	CapabilityID          domaininference.CapabilityID
	EndpointRef           string
	EndpointID            domaininference.EndpointID
	ModelRef              string
	ModelID               domaininference.ModelID
	RequiredFeatures      []string
	Parameters            domaininference.Parameters
	ActorPrincipalID      string
	OnBehalfOfPrincipalID string
	Metadata              map[string]any
	// ManagedWorkloadMode selects the replacement managed-inference workload
	// contract for side-effect-free authorization checks. It is ignored by the
	// legacy inference authority.
	ManagedWorkloadMode domaininference.WorkloadMode
}

type ResolveResult struct {
	Allowed         bool
	Decision        domaininference.PolicyDecision
	Profile         domaininference.Profile
	Capability      domaininference.Capability
	Endpoint        domaininference.Endpoint
	Model           domaininference.Model
	Credential      domaininference.Credential
	Secret          domaininference.Secret
	CredentialGrant domaininference.CredentialGrant
}

type InvokeRequest struct {
	Resolve             ResolveRequest
	Messages            []domaininference.Message
	ImageInputs         []domaininference.ImageInput
	Prompt              string
	Input               string
	RequestID           string
	AutomationID        string
	AutomationRunID     string
	SemanticRuleID      string
	EmbeddingBindingKey string
	SemanticIndexID     string
	BudgetScopeID       domaininference.BudgetScopeID
	BudgetAttemptID     domaininference.BudgetAttemptID
	BudgetRetry         bool
	BudgetRetryIndex    int64
	BatchItems          int64
	// ManagedProfileVersionID explicitly selects the replacement inference
	// authority. An exact managed profile-version ID in Resolve.ProfileRef is
	// also recognized for transitional callers.
	ManagedProfileVersionID string
	ManagedAttemptID        string
	ManagedRoutePriority    uint32
	ManagedUsageMode        domaininference.WorkloadMode
	ManagedDataClasses      []string
	Metadata                map[string]any
	// ReuseUnchangedPolicyDecision is set by the daemon's query embedding
	// path. It permits reuse of durable evidence within this invocation, not
	// reuse of an earlier authorization evaluation.
	ReuseUnchangedPolicyDecision bool
	// AfterAuthorization is called after an allowed routing/policy decision and
	// before connector, budget, or credential access. Returning an error stops
	// the invocation before any provider access.
	AfterAuthorization func(context.Context, ResolveResult) error
	// BeforeProviderAttempt is called after connector, budget, credential, and
	// cancellation checks, immediately before the connector can observe the
	// request. Returning an error prevents provider access. Callers use it to
	// durably establish their provider-start fence.
	BeforeProviderAttempt func(context.Context, ResolveResult) error
	// BeforeManagedEmbeddingCompletion is called only for a successful managed
	// embedding provider response, after output validation and before the
	// authoritative inference attempt is completed as SUCCEEDED. Managed
	// generation workers use it to durably stage exact vector bytes through the
	// common embedding-set path. Returning an error records a known failed
	// persistence outcome and prevents the vector from being returned.
	BeforeManagedEmbeddingCompletion func(context.Context, []float64) error
	// ManagedEmbeddingCompletionFailureReason classifies a failed managed
	// embedding completion fence without persisting callback error text. The
	// default remains result_persistence_failed for stored-generation callers.
	ManagedEmbeddingCompletionFailureReason string
	// DeferManagedEmbeddingCompletion is an internal forwarding flag. It keeps
	// the leader-owned attempt non-terminal until the originating node confirms
	// that its durable embedding-set completion callback has finished.
	DeferManagedEmbeddingCompletion bool
}

// ManagedEmbeddingCompletionReceipt contains the leader's durable attempt
// inputs needed to finalize a provider-successful embedding after the caller
// confirms local set persistence. It intentionally excludes provider output.
type ManagedEmbeddingCompletionReceipt struct {
	AttemptID         string                        `json:"attempt_id"`
	ResourceScope     domaininference.ResourceScope `json:"resource_scope"`
	RequestID         string                        `json:"request_id"`
	UsageKnown        bool                          `json:"usage_known"`
	InputTokens       int64                         `json:"input_tokens,omitempty"`
	OutputTokens      int64                         `json:"output_tokens,omitempty"`
	ProviderMillis    int64                         `json:"provider_millis"`
	ProviderRequestID string                        `json:"provider_request_id,omitempty"`
	TokenCountSource  string                        `json:"token_count_source,omitempty"`
	UsageEvent        domaininference.UsageEvent    `json:"usage_event"`
}

// ManagedEmbeddingCompletionRequest acknowledges the caller's durable set
// callback result for a deferred managed embedding attempt.
type ManagedEmbeddingCompletionRequest struct {
	Receipt       ManagedEmbeddingCompletionReceipt `json:"receipt"`
	Succeeded     bool                              `json:"succeeded"`
	FailureReason string                            `json:"failure_reason,omitempty"`
}

type SemanticBudgetScopeRequest struct {
	SpaceID             string
	DomainID            string
	SemanticRuleID      string
	EmbeddingBindingKey string
	CorrelationID       string
	ProfileRef          string
	ProfileID           domaininference.ProfileID
	ActorPrincipalID    string
	Limits              domaininference.BudgetLimits
	TotalTimeout        time.Duration
}

type InvokeResponse struct {
	Allowed                    bool
	Decision                   domaininference.PolicyDecision
	ProviderRequestID          string
	Text                       string
	JSON                       map[string]any
	Embedding                  []float64
	Usage                      domaininference.Usage
	Status                     domaininference.UsageStatus
	UsageEventID               string
	ManagedEmbeddingCompletion *ManagedEmbeddingCompletionReceipt `json:"managed_embedding_completion,omitempty"`
}
