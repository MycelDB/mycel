package metrics

import "net/http"

const (
	DaemonReadinessMetric           = "mycel_daemon_readiness"
	RequestsTotalMetric             = "mycel_requests_total"
	RequestDurationSecondsMetric    = "mycel_request_duration_seconds"
	RevisionLagMetric               = "mycel_revision_lag"
	RetrievalCoverageMetric         = "mycel_retrieval_coverage_total"
	RetrievalCoverageFailuresMetric = "mycel_retrieval_coverage_failures_total"
	RetrievalBudgetOutcomesMetric   = "mycel_retrieval_budget_outcomes_total"
	ManagedGenerationWorkMetric     = "mycel_managed_generation_work"
	ManagedGenerationRetriesMetric  = "mycel_managed_generation_retries_total"
	MaintenanceOperationsMetric     = "mycel_maintenance_operations_total"
	InferenceAttemptsMetric         = "mycel_inference_attempts_total"
	ProviderRequestsMetric          = "mycel_provider_requests_total"
)

type Phase13 struct {
	registry *Registry
}

func NewPhase13() *Phase13 {
	return &Phase13{registry: MustRegistry(phase13Definitions()...)}
}

func (m *Phase13) SetDaemonReadiness(ready bool) {
	value := 0.0
	if ready {
		value = 1
	}
	_ = m.registry.Set(DaemonReadinessMetric, nil, value)
}

func (m *Phase13) ObserveRetrievalCoverage(policy, state string) {
	_ = m.registry.Add(RetrievalCoverageMetric, map[string]string{"policy": policy, "state": state}, 1)
}

func (m *Phase13) ObserveRetrievalBudget(kind, outcome string) {
	_ = m.registry.Add(RetrievalBudgetOutcomesMetric, map[string]string{"kind": kind, "outcome": outcome}, 1)
}

func (m *Phase13) SetManagedGenerationWork(state string, count uint64) {
	_ = m.registry.Set(ManagedGenerationWorkMetric, map[string]string{"state": state}, float64(count))
}

func (m *Phase13) ObserveManagedGenerationRetry(reason string) {
	_ = m.registry.Add(ManagedGenerationRetriesMetric, map[string]string{"reason": reason}, 1)
}

func (m *Phase13) ObserveMaintenanceOperation(operation, outcome string) {
	_ = m.registry.Add(MaintenanceOperationsMetric, map[string]string{"operation": operation, "outcome": outcome}, 1)
}

func (m *Phase13) ObserveInferenceAttempt(mode, outcome string) {
	_ = m.registry.Add(InferenceAttemptsMetric, map[string]string{"mode": mode, "outcome": outcome}, 1)
}

func (m *Phase13) ObserveProviderRequest(operation, outcome string) {
	_ = m.registry.Add(ProviderRequestsMetric, map[string]string{"operation": operation, "outcome": outcome}, 1)
}

func (m *Phase13) SetRevisionLag(subsystem, kind string, lag uint64) {
	_ = m.registry.Set(RevisionLagMetric, map[string]string{"subsystem": subsystem, "kind": kind}, float64(lag))
}

func (m *Phase13) Handler() http.Handler { return m.registry.Handler() }
func (m *Phase13) Registry() *Registry   { return m.registry }

func phase13Definitions() []Definition {
	subsystems := []string{"daemon", "graph", "embedding", "index", "lexical", "retrieval", "query", "inference", "storage"}
	operations := []string{"read", "write", "execute", "explain", "build", "validate", "compact", "inspect", "generate", "reconcile", "cancel"}
	outcomes := []string{"succeeded", "failed", "cancelled", "rejected", "partial", "unavailable"}
	return []Definition{
		{
			Name: DaemonReadinessMetric, Help: "Whether the daemon application readiness gate is currently satisfied.", Type: Gauge,
		},
		{
			Name: RequestsTotalMetric, Help: "Bounded daemon request outcomes by subsystem and operation.", Type: Counter,
			Labels: []Label{{Name: "subsystem", AllowedValues: subsystems}, {Name: "operation", AllowedValues: operations}, {Name: "outcome", AllowedValues: outcomes}},
		},
		{
			Name: RequestDurationSecondsMetric, Help: "Bounded daemon request duration by subsystem and operation.", Type: Histogram,
			Labels:  []Label{{Name: "subsystem", AllowedValues: subsystems}, {Name: "operation", AllowedValues: operations}},
			Buckets: []float64{0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5, 10},
		},
		{
			Name: RevisionLagMetric, Help: "Diagnostic lag between authoritative and local subsystem revisions.", Type: Gauge,
			Labels: []Label{{Name: "subsystem", AllowedValues: []string{"graph", "embedding", "index", "lexical", "retrieval", "query"}}, {Name: "kind", AllowedValues: []string{"data", "security", "searchable", "durable", "statistics"}}},
		},
		{
			Name: RetrievalCoverageMetric, Help: "Successful retrieval coverage outcomes by bounded policy class.", Type: Counter,
			Labels: []Label{{Name: "policy", AllowedValues: []string{"strict", "bounded_wait", "allow_partial", "fallback"}}, {Name: "state", AllowedValues: []string{"complete", "fallback", "partial"}}},
		},
		{
			Name: RetrievalCoverageFailuresMetric, Help: "Retrieval requests that failed or degraded because complete coverage was unavailable.", Type: Counter,
			Labels: []Label{{Name: "reason", AllowedValues: []string{"missing_generation", "stale_generation", "retention_expired", "budget_exhausted", "fallback_rejected", "security_fence"}}, {Name: "policy", AllowedValues: []string{"strict", "bounded_wait", "allow_partial", "fallback", "unknown"}}},
		},
		{
			Name: RetrievalBudgetOutcomesMetric, Help: "Retrieval request outcomes at bounded execution-budget dimensions.", Type: Counter,
			Labels: []Label{{Name: "kind", AllowedValues: []string{"candidates", "lexical_bytes", "lexical_documents", "postings", "retained_memory", "term_expansions", "unknown", "vector_bytes", "vectors"}}, {Name: "outcome", AllowedValues: []string{"exhausted", "partial", "within"}}},
		},
		{
			Name: ManagedGenerationWorkMetric, Help: "Current managed-generation work items by bounded lifecycle state.", Type: Gauge,
			Labels: []Label{{Name: "state", AllowedValues: []string{"failed", "pending", "retry_wait", "running"}}},
		},
		{
			Name: ManagedGenerationRetriesMetric, Help: "Durably recorded managed-generation retries by bounded reason class.", Type: Counter,
			Labels: []Label{{Name: "reason", AllowedValues: []string{"authorization", "configuration", "internal", "provider", "rate_limited", "storage"}}},
		},
		{
			Name: MaintenanceOperationsMetric, Help: "Retrieval maintenance operation terminal outcomes.", Type: Counter,
			Labels: []Label{{Name: "operation", AllowedValues: []string{"build", "validate", "compact", "inspect", "generate", "reconcile", "cancel"}}, {Name: "outcome", AllowedValues: outcomes}},
		},
		{
			Name: InferenceAttemptsMetric, Help: "Authoritative inference attempt outcomes without principal or resource identifiers.", Type: Counter,
			Labels: []Label{{Name: "mode", AllowedValues: []string{"query", "managed_generation", "automation", "procedure"}}, {Name: "outcome", AllowedValues: []string{"succeeded", "failed", "cancelled", "rejected", "ambiguous", "rate_limited"}}},
		},
		{
			Name: ProviderRequestsMetric, Help: "Provider request outcomes and bounded rate-limit evidence.", Type: Counter,
			Labels: []Label{{Name: "operation", AllowedValues: []string{"embed", "chat", "summarize", "classify"}}, {Name: "outcome", AllowedValues: []string{"succeeded", "failed", "timeout", "rate_limited", "refused", "cancelled"}}},
		},
	}
}
