package inference

import (
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

type WorkloadMode string

const (
	WorkloadInteractive       WorkloadMode = "INTERACTIVE"
	WorkloadAutomation        WorkloadMode = "AUTOMATION"
	WorkloadBackground        WorkloadMode = "BACKGROUND"
	WorkloadRetrieval         WorkloadMode = "RETRIEVAL"
	WorkloadManagedGeneration WorkloadMode = "MANAGED_GENERATION"
)

type PrivacyRequirementContract struct {
	AllowedPrivacyClasses []string `json:"allowed_privacy_classes,omitempty"`
	RequireLocalEndpoint  bool     `json:"require_local_endpoint,omitempty"`
	DisallowThirdParty    bool     `json:"disallow_third_party,omitempty"`
}

type RouteTarget struct {
	EndpointVersionID   string `json:"endpoint_version_id"`
	ModelVersionID      string `json:"model_version_id"`
	CapabilityVersionID string `json:"capability_version_id"`
	CredentialID        string `json:"credential_id,omitempty"`
	Priority            uint32 `json:"priority"`
	FailoverEligible    bool   `json:"failover_eligible,omitempty"`
}

type RoutePolicyContract struct {
	OrderedTargets         []RouteTarget `json:"ordered_targets"`
	RetryAmbiguousOutcomes bool          `json:"retry_ambiguous_outcomes,omitempty"`
	MaximumAttempts        uint32        `json:"maximum_attempts"`
	StructuralFingerprint  string        `json:"structural_fingerprint"`
}

type InferenceProfile struct {
	ID              string            `json:"id"`
	Scope           ResourceScope     `json:"scope"`
	Key             string            `json:"key"`
	DisplayName     string            `json:"display_name"`
	Description     string            `json:"description,omitempty"`
	ActiveVersionID string            `json:"active_version_id,omitempty"`
	ETag            string            `json:"etag"`
	Labels          map[string]string `json:"labels,omitempty"`
	CreateRevision  uint64            `json:"create_revision,omitempty"`
	UpdateRevision  uint64            `json:"update_revision,omitempty"`
	CreateTime      time.Time         `json:"create_time"`
	UpdateTime      time.Time         `json:"update_time"`
	DeleteTime      time.Time         `json:"delete_time,omitempty"`
}

type InferenceProfileVersion struct {
	ID                        string                                 `json:"id"`
	ProfileID                 string                                 `json:"profile_id"`
	Version                   uint64                                 `json:"version"`
	Scope                     ResourceScope                          `json:"scope"`
	Operation                 string                                 `json:"operation"`
	UsageModes                []WorkloadMode                         `json:"usage_modes"`
	EmbeddingTypeID           string                                 `json:"embedding_type_id,omitempty"`
	EmbeddingTypeFingerprint  string                                 `json:"embedding_type_fingerprint,omitempty"`
	EmbeddingTypeUsageClaimID string                                 `json:"embedding_type_usage_claim_id,omitempty"`
	ModelVersionID            string                                 `json:"model_version_id"`
	Preprocessing             PreprocessingContract                  `json:"preprocessing_contract"`
	Output                    OutputContract                         `json:"output_contract"`
	PrivacyRequirement        PrivacyRequirementContract             `json:"privacy_requirement"`
	RoutePolicy               RoutePolicyContract                    `json:"route_policy"`
	BudgetPolicyVersionID     string                                 `json:"budget_policy_version_id,omitempty"`
	ParameterDefinitions      []ParameterDefinition                  `json:"parameter_definitions,omitempty"`
	DefaultParameters         map[string]catalogmodel.ParameterValue `json:"default_parameters,omitempty"`
	ResolvedDependencies      []catalogmodel.ResolvedDependency      `json:"resolved_dependencies,omitempty"`
	StructuralFingerprint     string                                 `json:"structural_fingerprint"`
	Lifecycle                 catalogmodel.Lifecycle                 `json:"lifecycle"`
	Readiness                 catalogmodel.Readiness                 `json:"readiness"`
	Diagnostics               []catalogmodel.ValidationDiagnostic    `json:"diagnostics,omitempty"`
	ETag                      string                                 `json:"etag"`
	CreateRevision            uint64                                 `json:"create_revision,omitempty"`
	UpdateRevision            uint64                                 `json:"update_revision,omitempty"`
	CreateTime                time.Time                              `json:"create_time"`
	UpdateTime                time.Time                              `json:"update_time"`
}

type BudgetLimitsContract struct {
	MaximumRequests                 int64  `json:"maximum_requests,omitempty"`
	MaximumAttempts                 int64  `json:"maximum_attempts,omitempty"`
	MaximumRetryAttempts            int64  `json:"maximum_retry_attempts,omitempty"`
	MaximumConcurrentProviderCalls  int64  `json:"maximum_concurrent_provider_calls,omitempty"`
	BatchingMode                    string `json:"batching_mode"`
	MaximumBatchItems               int64  `json:"maximum_batch_items,omitempty"`
	MaximumInputTokensPerRequest    int64  `json:"maximum_input_tokens_per_request,omitempty"`
	MaximumOutputTokensPerRequest   int64  `json:"maximum_output_tokens_per_request,omitempty"`
	MaximumInputTokens              int64  `json:"maximum_input_tokens,omitempty"`
	MaximumOutputTokens             int64  `json:"maximum_output_tokens,omitempty"`
	MaximumProviderMillisPerRequest int64  `json:"maximum_provider_millis_per_request,omitempty"`
	MaximumProviderMillis           int64  `json:"maximum_provider_millis,omitempty"`
	Currency                        string `json:"currency,omitempty"`
	PriceDefinitionVersionID        string `json:"price_definition_version_id,omitempty"`
	MaximumEstimatedCostMicros      int64  `json:"maximum_estimated_cost_micros,omitempty"`
}

type InferenceBudgetPolicy struct {
	ID              string            `json:"id"`
	Scope           ResourceScope     `json:"scope"`
	Key             string            `json:"key"`
	DisplayName     string            `json:"display_name"`
	Description     string            `json:"description,omitempty"`
	ActiveVersionID string            `json:"active_version_id,omitempty"`
	ETag            string            `json:"etag"`
	Labels          map[string]string `json:"labels,omitempty"`
	CreateRevision  uint64            `json:"create_revision,omitempty"`
	UpdateRevision  uint64            `json:"update_revision,omitempty"`
	CreateTime      time.Time         `json:"create_time"`
	UpdateTime      time.Time         `json:"update_time"`
}

type InferenceBudgetPolicyVersion struct {
	ID                    string                              `json:"id"`
	PolicyID              string                              `json:"policy_id"`
	Version               uint64                              `json:"version"`
	Scope                 ResourceScope                       `json:"scope"`
	Operations            []string                            `json:"operations"`
	UsageModes            []WorkloadMode                      `json:"usage_modes"`
	Limits                BudgetLimitsContract                `json:"limits"`
	ResolvedDependencies  []catalogmodel.ResolvedDependency   `json:"resolved_dependencies,omitempty"`
	StructuralFingerprint string                              `json:"structural_fingerprint"`
	Lifecycle             catalogmodel.Lifecycle              `json:"lifecycle"`
	Readiness             catalogmodel.Readiness              `json:"readiness"`
	Diagnostics           []catalogmodel.ValidationDiagnostic `json:"diagnostics,omitempty"`
	ETag                  string                              `json:"etag"`
	CreateRevision        uint64                              `json:"create_revision,omitempty"`
	UpdateRevision        uint64                              `json:"update_revision,omitempty"`
	CreateTime            time.Time                           `json:"create_time"`
	UpdateTime            time.Time                           `json:"update_time"`
}
