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

type ManagedCredentialStatus string

const (
	ManagedCredentialActive   ManagedCredentialStatus = "ACTIVE"
	ManagedCredentialDisabled ManagedCredentialStatus = "DISABLED"
	ManagedCredentialRevoked  ManagedCredentialStatus = "REVOKED"
)

type InferenceCredential struct {
	ID                          string                  `json:"id"`
	Scope                       ResourceScope           `json:"scope"`
	Key                         string                  `json:"key"`
	DisplayName                 string                  `json:"display_name"`
	EndpointID                  string                  `json:"endpoint_id"`
	AuthType                    CredentialAuthType      `json:"auth_type"`
	Status                      ManagedCredentialStatus `json:"status"`
	CurrentSecretVersion        uint64                  `json:"current_secret_version,omitempty"`
	SecretSuffix                string                  `json:"secret_suffix,omitempty"`
	ETag                        string                  `json:"etag"`
	AuthorizationRevisionToken  string                  `json:"authorization_revision_token"`
	GlobalAuthorizationRevision uint64                  `json:"global_authorization_revision"`
	SpaceAuthorizationRevision  uint64                  `json:"space_authorization_revision,omitempty"`
	Labels                      map[string]string       `json:"labels,omitempty"`
	CreateRevision              uint64                  `json:"create_revision"`
	UpdateRevision              uint64                  `json:"update_revision"`
	CreateTime                  time.Time               `json:"create_time"`
	UpdateTime                  time.Time               `json:"update_time"`
	RotateTime                  time.Time               `json:"rotate_time,omitempty"`
	RevokeTime                  time.Time               `json:"revoke_time,omitempty"`
	DeleteTime                  time.Time               `json:"delete_time,omitempty"`
	LastStatusReason            string                  `json:"last_status_reason,omitempty"`
}

type InferenceCredentialSecretVersion struct {
	CredentialID       string    `json:"credential_id"`
	Version            uint64    `json:"version"`
	Ciphertext         []byte    `json:"ciphertext"`
	SecretCommitment   string    `json:"secret_commitment"`
	CreateRevision     uint64    `json:"create_revision"`
	AuthorizationToken string    `json:"authorization_revision_token"`
	CreateTime         time.Time `json:"create_time"`
}

type InferenceAuthorizationState string

const (
	InferenceAuthorizationActive  InferenceAuthorizationState = "ACTIVE"
	InferenceAuthorizationExpired InferenceAuthorizationState = "EXPIRED"
	InferenceAuthorizationRevoked InferenceAuthorizationState = "REVOKED"
)

type InferencePolicyAction string

const (
	InferencePolicyAllow    InferencePolicyAction = "ALLOW"
	InferencePolicyRestrict InferencePolicyAction = "RESTRICT"
	InferencePolicyDeny     InferencePolicyAction = "DENY"
)

type InferenceWorkloadScope struct {
	ResourceScope       ResourceScope `json:"resource_scope"`
	PrincipalID         string        `json:"principal_id,omitempty"`
	DefinitionVersionID string        `json:"definition_version_id,omitempty"`
	ProcedureID         string        `json:"procedure_id,omitempty"`
	AutomationID        string        `json:"automation_id,omitempty"`
	InvocationID        string        `json:"invocation_id,omitempty"`
	RunID               string        `json:"run_id,omitempty"`
}

type InferenceCredentialGrant struct {
	ID                          string                      `json:"id"`
	Revision                    uint64                      `json:"revision"`
	ResourceScope               ResourceScope               `json:"resource_scope"`
	CredentialID                string                      `json:"credential_id"`
	WorkloadScope               InferenceWorkloadScope      `json:"workload_scope"`
	Operations                  []string                    `json:"operations"`
	UsageModes                  []WorkloadMode              `json:"usage_modes"`
	ProfileVersionIDs           []string                    `json:"profile_version_ids,omitempty"`
	CapabilityVersionIDs        []string                    `json:"capability_version_ids,omitempty"`
	ActorPrincipalIDs           []string                    `json:"actor_principal_ids"`
	OnBehalfOfPrincipalIDs      []string                    `json:"on_behalf_of_principal_ids,omitempty"`
	Priority                    int32                       `json:"priority,omitempty"`
	State                       InferenceAuthorizationState `json:"state"`
	ETag                        string                      `json:"etag"`
	AuthorizationRevisionToken  string                      `json:"authorization_revision_token"`
	GlobalAuthorizationRevision uint64                      `json:"global_authorization_revision"`
	SpaceAuthorizationRevision  uint64                      `json:"space_authorization_revision,omitempty"`
	CreateRevision              uint64                      `json:"create_revision"`
	UpdateRevision              uint64                      `json:"update_revision"`
	CreateTime                  time.Time                   `json:"create_time"`
	UpdateTime                  time.Time                   `json:"update_time"`
	ExpireTime                  time.Time                   `json:"expire_time,omitempty"`
	RevokeTime                  time.Time                   `json:"revoke_time,omitempty"`
	RevokeReason                string                      `json:"revoke_reason,omitempty"`
}

type InferenceAuthorizationPolicy struct {
	ID                          string                      `json:"id"`
	Revision                    uint64                      `json:"revision"`
	ResourceScope               ResourceScope               `json:"resource_scope"`
	WorkloadScope               InferenceWorkloadScope      `json:"workload_scope"`
	Operations                  []string                    `json:"operations,omitempty"`
	UsageModes                  []WorkloadMode              `json:"usage_modes,omitempty"`
	ProfileVersionIDs           []string                    `json:"profile_version_ids,omitempty"`
	EndpointVersionIDs          []string                    `json:"endpoint_version_ids,omitempty"`
	ModelVersionIDs             []string                    `json:"model_version_ids,omitempty"`
	CapabilityVersionIDs        []string                    `json:"capability_version_ids,omitempty"`
	Action                      InferencePolicyAction       `json:"action"`
	NoInference                 bool                        `json:"no_inference,omitempty"`
	PrivacyRequirement          PrivacyRequirementContract  `json:"privacy_requirement"`
	MaximumInputTokens          uint32                      `json:"maximum_input_tokens,omitempty"`
	MaximumOutputTokens         uint32                      `json:"maximum_output_tokens,omitempty"`
	MaximumRequestsPerRun       uint32                      `json:"maximum_requests_per_run,omitempty"`
	DataClasses                 []string                    `json:"data_classes,omitempty"`
	Priority                    int32                       `json:"priority,omitempty"`
	State                       InferenceAuthorizationState `json:"state"`
	ETag                        string                      `json:"etag"`
	AuthorizationRevisionToken  string                      `json:"authorization_revision_token"`
	GlobalAuthorizationRevision uint64                      `json:"global_authorization_revision"`
	SpaceAuthorizationRevision  uint64                      `json:"space_authorization_revision,omitempty"`
	CreateRevision              uint64                      `json:"create_revision"`
	UpdateRevision              uint64                      `json:"update_revision"`
	CreateTime                  time.Time                   `json:"create_time"`
	UpdateTime                  time.Time                   `json:"update_time"`
	ExpireTime                  time.Time                   `json:"expire_time,omitempty"`
	ExpireReason                string                      `json:"expire_reason,omitempty"`
}

type InferenceAttemptState string

const (
	InferenceAttemptAdmitted        InferenceAttemptState = "ADMITTED"
	InferenceAttemptBudgetReserved  InferenceAttemptState = "BUDGET_RESERVED"
	InferenceAttemptProviderStarted InferenceAttemptState = "PROVIDER_STARTED"
	InferenceAttemptSucceeded       InferenceAttemptState = "SUCCEEDED"
	InferenceAttemptFailed          InferenceAttemptState = "FAILED"
	InferenceAttemptCancelled       InferenceAttemptState = "CANCELLED"
	InferenceAttemptAmbiguous       InferenceAttemptState = "AMBIGUOUS"
	InferenceAttemptDenied          InferenceAttemptState = "DENIED"
)

type InferenceAttempt struct {
	ID                         string                 `json:"id"`
	RequestID                  string                 `json:"request_id"`
	DuplicateOfAttemptID       string                 `json:"duplicate_of_attempt_id,omitempty"`
	ResourceScope              ResourceScope          `json:"resource_scope"`
	WorkloadScope              InferenceWorkloadScope `json:"workload_scope"`
	ActorPrincipalID           string                 `json:"actor_principal_id"`
	OnBehalfOfPrincipalID      string                 `json:"on_behalf_of_principal_id,omitempty"`
	Operation                  string                 `json:"operation"`
	UsageMode                  WorkloadMode           `json:"usage_mode"`
	State                      InferenceAttemptState  `json:"state"`
	ProfileVersionID           string                 `json:"profile_version_id"`
	EndpointVersionID          string                 `json:"endpoint_version_id,omitempty"`
	ModelVersionID             string                 `json:"model_version_id,omitempty"`
	CapabilityVersionID        string                 `json:"capability_version_id,omitempty"`
	CredentialID               string                 `json:"credential_id,omitempty"`
	CredentialSecretVersion    uint64                 `json:"credential_secret_version,omitempty"`
	CredentialGrantID          string                 `json:"credential_grant_id,omitempty"`
	AuthorizationPolicyID      string                 `json:"authorization_policy_id,omitempty"`
	AuthorizationPolicyIDs     []string               `json:"authorization_policy_ids,omitempty"`
	BudgetPolicyVersionID      string                 `json:"budget_policy_version_id,omitempty"`
	BudgetReservationID        string                 `json:"budget_reservation_id,omitempty"`
	PriceDefinitionVersionID   string                 `json:"price_definition_version_id,omitempty"`
	Sequence                   uint64                 `json:"sequence"`
	ProviderStartFenced        bool                   `json:"provider_start_fenced,omitempty"`
	Retry                      bool                   `json:"retry,omitempty"`
	RetryIndex                 int64                  `json:"retry_index,omitempty"`
	BatchItems                 int64                  `json:"batch_items"`
	DataClasses                []string               `json:"data_classes,omitempty"`
	ReservedInputTokens        int64                  `json:"reserved_input_tokens,omitempty"`
	ReservedOutputTokens       int64                  `json:"reserved_output_tokens,omitempty"`
	ReservedProviderMillis     int64                  `json:"reserved_provider_millis,omitempty"`
	ReservedCostMicros         int64                  `json:"reserved_cost_micros,omitempty"`
	ReservedUntil              time.Time              `json:"reserved_until,omitempty"`
	UsageKnown                 bool                   `json:"usage_known,omitempty"`
	OutcomeKnown               bool                   `json:"outcome_known,omitempty"`
	ProviderDurationKnown      bool                   `json:"provider_duration_known,omitempty"`
	InputTokens                int64                  `json:"input_tokens,omitempty"`
	OutputTokens               int64                  `json:"output_tokens,omitempty"`
	ProviderMillis             int64                  `json:"provider_millis,omitempty"`
	ChargedCostMicros          int64                  `json:"charged_cost_micros,omitempty"`
	ProviderRequestID          string                 `json:"provider_request_id,omitempty"`
	ErrorReason                string                 `json:"error_reason,omitempty"`
	SanitizedEvidence          map[string]string      `json:"sanitized_evidence,omitempty"`
	AuthorizationRevisionToken string                 `json:"authorization_revision_token"`
	CreateRevision             uint64                 `json:"create_revision"`
	UpdateRevision             uint64                 `json:"update_revision"`
	AdmittedTime               time.Time              `json:"admitted_time"`
	ProviderStartTime          time.Time              `json:"provider_start_time,omitempty"`
	CompletedTime              time.Time              `json:"completed_time,omitempty"`
	UpdateTime                 time.Time              `json:"update_time"`
}

type InferenceAttemptEvent struct {
	Sequence   uint64                `json:"sequence"`
	AttemptID  string                `json:"attempt_id"`
	State      InferenceAttemptState `json:"state"`
	Attempt    InferenceAttempt      `json:"attempt"`
	RecordedAt time.Time             `json:"recorded_at"`
}

type InferenceBudgetUsageStatus struct {
	BudgetPolicyVersionID string                 `json:"budget_policy_version_id"`
	WorkloadScope         InferenceWorkloadScope `json:"workload_scope"`
	EffectiveLimits       BudgetLimitsContract   `json:"effective_limits"`
	Usage                 BudgetUsage            `json:"usage"`
	WindowStartTime       time.Time              `json:"window_start_time,omitempty"`
	WindowEndTime         time.Time              `json:"window_end_time,omitempty"`
	ObservedRevision      uint64                 `json:"observed_revision"`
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
