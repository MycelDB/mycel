// Package service implements exact and replica-local accelerated vector
// retrieval over coherent snapshot/security-bound read views. Public scores
// always come from authoritative Float32 vectors.
package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	"github.com/myceldb/mycel/internal/embedding/numerical"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	retrievalsecurity "github.com/myceldb/mycel/internal/retrieval/security"
)

type ANNRuntimePolicy struct {
	MinimumSearchEffort             int
	MinimumInnerProductSearchEffort int
	MaximumSearchEffort             int
	ExactFilteredCandidateThreshold uint64
	MinimumCandidateBudget          uint64
	ProgressiveSegmentSearch        bool
}

func (policy ANNRuntimePolicy) normalized() ANNRuntimePolicy {
	if policy.MinimumSearchEffort == 0 {
		policy.MinimumSearchEffort = minimumANNSearchEffort
	}
	if policy.MaximumSearchEffort == 0 {
		policy.MaximumSearchEffort = maximumANNSearchEffort
	}
	return policy
}

func (policy ANNRuntimePolicy) Validate() error {
	policy = policy.normalized()
	if policy.MinimumSearchEffort < minimumANNSearchEffort || policy.MinimumSearchEffort > policy.MaximumSearchEffort || policy.MaximumSearchEffort > maximumANNSearchEffort {
		return errors.New("retrieval service: ANN search effort policy is outside accepted bounds")
	}
	if policy.MinimumInnerProductSearchEffort != 0 && (policy.MinimumInnerProductSearchEffort < policy.MinimumSearchEffort || policy.MinimumInnerProductSearchEffort > policy.MaximumSearchEffort) {
		return errors.New("retrieval service: ANN inner-product effort policy is outside accepted bounds")
	}
	if policy.ExactFilteredCandidateThreshold > 10_000 {
		return errors.New("retrieval service: ANN exact-filtered threshold exceeds 10000 candidates")
	}
	if policy.MinimumCandidateBudget > retrievalmodel.HardExecutionBudget().MaximumCandidatesExamined {
		return errors.New("retrieval service: ANN minimum candidate budget exceeds the hard ceiling")
	}
	return nil
}

// BenchmarkCandidateANNRuntimePolicy is qualification-only until the Phase 6
// representative, stress, release-scale, recovery and cross-architecture gates
// pass. New() deliberately continues to install the conservative legacy policy.
func BenchmarkCandidateANNRuntimePolicy() ANNRuntimePolicy {
	return ANNRuntimePolicy{
		MinimumSearchEffort: 200, MinimumInnerProductSearchEffort: 1_600, MaximumSearchEffort: maximumANNSearchEffort,
		ExactFilteredCandidateThreshold: 2_048, MinimumCandidateBudget: 500_000,
	}
}

// ProgressiveDiagnosticANNRuntimePolicy retains the disproved finalist's hard
// ceilings for source-level diagnostics. Release-scale evidence rejected this
// strategy, so it must not be selected as a production or release policy.
func ProgressiveDiagnosticANNRuntimePolicy() ANNRuntimePolicy {
	policy := BenchmarkCandidateANNRuntimePolicy()
	policy.ProgressiveSegmentSearch = true
	return policy
}

func (policy ANNRuntimePolicy) minimumSearchEffort(metric indexmodel.Metric) int {
	if metric == indexmodel.MetricInnerProduct && policy.MinimumInnerProductSearchEffort != 0 {
		return policy.MinimumInnerProductSearchEffort
	}
	return policy.MinimumSearchEffort
}

type ObservabilityObserver interface {
	SetRevisionLag(subsystem, kind string, lag uint64)
}

type Module struct {
	catalog         Catalog
	generations     GenerationStore
	population      PopulationSource
	types           EmbeddingTypeReader
	security        retrievalsecurity.Controller
	coverageCeiling *retrievalmodel.CoverageBudget
	executionBudget retrievalmodel.ExecutionBudget
	annRuntime      ANNRuntimePolicy
	observer        ObservabilityObserver
	lexicalMu       sync.RWMutex
	lexical         LexicalRuntime
}

func New(catalog Catalog, generations GenerationStore, population PopulationSource, types EmbeddingTypeReader, security retrievalsecurity.Controller, coverageCeiling *retrievalmodel.CoverageBudget, executionBudget *retrievalmodel.ExecutionBudget) (*Module, error) {
	return NewWithANNRuntimePolicy(catalog, generations, population, types, security, coverageCeiling, executionBudget, nil)
}

func NewWithANNRuntimePolicy(catalog Catalog, generations GenerationStore, population PopulationSource, types EmbeddingTypeReader, security retrievalsecurity.Controller, coverageCeiling *retrievalmodel.CoverageBudget, executionBudget *retrievalmodel.ExecutionBudget, annRuntime *ANNRuntimePolicy) (*Module, error) {
	if catalog == nil || generations == nil || population == nil || types == nil || security == nil {
		return nil, errors.New("retrieval service: catalog, generation store, population source, embedding types, and security controller are required")
	}
	budget := retrievalmodel.DefaultExecutionBudget()
	if executionBudget != nil {
		budget = *executionBudget
	}
	if _, err := newExecutionTracker(budget); err != nil {
		return nil, err
	}
	if _, err := retrievalmodel.ResolveCoverageBudget(nil, coverageCeiling); err != nil {
		return nil, err
	}
	policy := ANNRuntimePolicy{}.normalized()
	if annRuntime != nil {
		policy = annRuntime.normalized()
	}
	if err := policy.Validate(); err != nil {
		return nil, err
	}
	if budget.MaximumCandidatesExamined < policy.MinimumCandidateBudget {
		return nil, errors.New("retrieval service: execution candidate budget is below the ANN runtime policy minimum")
	}
	var immutableCoverageCeiling *retrievalmodel.CoverageBudget
	if coverageCeiling != nil {
		copy := *coverageCeiling
		immutableCoverageCeiling = &copy
	}
	return &Module{
		catalog: catalog, generations: generations, population: population, types: types, security: security,
		coverageCeiling: immutableCoverageCeiling, executionBudget: budget, annRuntime: policy,
	}, nil
}

func (m *Module) SetObservabilityObserver(observer ObservabilityObserver) {
	if m != nil {
		m.observer = observer
	}
}

// RecheckSecurityBinding performs a current authorization decision without
// opening index/vector state or consuming provider and retrieval budgets.
func (m *Module) RecheckSecurityBinding(ctx context.Context, binding retrievalmodel.SecurityBinding) error {
	if err := m.security.Recheck(ctx, binding); err != nil {
		m.setSecurityRevisionLag(1)
		return authorizationChanged(err)
	}
	m.setSecurityRevisionLag(0)
	return nil
}

func (m *Module) ExecuteExact(ctx context.Context, request ExecuteRequest) (retrievalmodel.ExecuteResult, error) {
	started := time.Now()
	view, err := m.OpenVectorReadView(ctx, request)
	if err != nil {
		return retrievalmodel.ExecuteResult{}, err
	}
	defer view.Close()
	tracker, err := newExecutionTracker(resolveExecutionBudget(m.executionBudget, request.ExecutionBudget))
	if err != nil {
		return retrievalmodel.ExecuteResult{}, err
	}
	metric, err := metricForType(view.EmbeddingType)
	if err != nil {
		return retrievalmodel.ExecuteResult{}, err
	}
	if view.Version.ID != "" && view.Version.VectorConfiguration.Metric != metric {
		return retrievalmodel.ExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonIndexVersionIncompatible, "execute exact retrieval", "index metric does not match the immutable embedding type", nil)
	}
	evidence := func(reference retrievalmodel.EmbeddingReference, score numerical.Score) retrievalmodel.VectorEvidence {
		freshness := reference.Freshness
		if freshness == "" {
			freshness = derivedmodel.FreshnessCurrent
		}
		return retrievalmodel.VectorEvidence{
			EmbeddingID: reference.EmbeddingID, SetID: reference.SetID, DefinitionVersionID: reference.DefinitionVersionID,
			IndexID: view.Index.ID, IndexVersionID: view.Version.ID, IndexGenerationID: view.CandidateGeneration[reference.EmbeddingID],
			Metric: metric, RawMetricValue: score.RawMetricValue, RawMetricOrientation: score.RawMetricOrientation,
			Fallback: view.CandidateFallback[reference.EmbeddingID], Freshness: freshness,
		}
	}
	var scored []retrievalmodel.ScoredCandidate
	if view.Evidence.AchievedPolicy.Accuracy == retrievalmodel.AccuracyApproximate {
		annCandidates, truncated, searchErr := m.vectorANNSearch(ctx, view, request.QueryVectorFloat32LE, request.Limit, request.MinimumScore != nil, tracker)
		if searchErr != nil {
			return retrievalmodel.ExecuteResult{}, searchErr
		}
		if truncated {
			if view.Evidence.RequestedPolicy.PartialResults != retrievalmodel.PartialResultsAllow {
				return retrievalmodel.ExecuteResult{}, retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "execute approximate retrieval", "ANN candidate budget was exhausted before search completed", nil)
			}
			markANNPartial(view)
		}
		base, searchErr := VectorExactSearch(ctx, view.FlatBaseCandidates, view.References, view.VectorHandle, view.EmbeddingType, request.QueryVectorFloat32LE, request.MinimumScore, evidence, tracker)
		if searchErr != nil {
			return retrievalmodel.ExecuteResult{}, searchErr
		}
		pending, searchErr := VectorDeltaSearch(ctx, view.PendingCandidates, view.References, view.VectorHandle, view.EmbeddingType, request.QueryVectorFloat32LE, request.MinimumScore, evidence, tracker)
		if searchErr != nil {
			return retrievalmodel.ExecuteResult{}, searchErr
		}
		reranked, searchErr := vectorRerankDiscovered(ctx, annCandidates, view.References, view.VectorHandle, view.EmbeddingType, request.QueryVectorFloat32LE, request.MinimumScore, evidence, func(candidateCtx context.Context, reference retrievalmodel.EmbeddingReference) (bool, error) {
			return m.annRerankCandidateEligible(candidateCtx, view, reference)
		}, tracker)
		if searchErr != nil {
			return retrievalmodel.ExecuteResult{}, searchErr
		}
		scored = append(scored, base...)
		scored = append(scored, pending...)
		scored = append(scored, reranked...)
	} else {
		base, searchErr := VectorExactSearch(ctx, view.BaseCandidates, view.References, view.VectorHandle, view.EmbeddingType, request.QueryVectorFloat32LE, request.MinimumScore, evidence, tracker)
		if searchErr != nil {
			return retrievalmodel.ExecuteResult{}, searchErr
		}
		pending, searchErr := VectorDeltaSearch(ctx, view.PendingCandidates, view.References, view.VectorHandle, view.EmbeddingType, request.QueryVectorFloat32LE, request.MinimumScore, evidence, tracker)
		if searchErr != nil {
			return retrievalmodel.ExecuteResult{}, searchErr
		}
		scored = append(scored, base...)
		scored = append(scored, pending...)
	}
	aggregated, err := EntityAggregate(scored)
	if err != nil {
		return retrievalmodel.ExecuteResult{}, err
	}
	results, err := m.finalizeSecurity(ctx, view, aggregated, request.Limit)
	if err != nil {
		return retrievalmodel.ExecuteResult{}, err
	}
	view.Statistics.CandidatesExamined = tracker.stats.CandidatesExamined
	view.Statistics.VectorsScored = tracker.stats.VectorsScored
	view.Statistics.AuthoritativeVectorBytesRead = tracker.stats.AuthoritativeVectorBytesRead
	view.Statistics.Elapsed = time.Since(started)
	return retrievalmodel.ExecuteResult{Results: results, Evidence: view.Evidence, Statistics: view.Statistics}, nil
}

func resolveExecutionBudget(server retrievalmodel.ExecutionBudget, requested *retrievalmodel.ExecutionBudget) retrievalmodel.ExecutionBudget {
	if requested == nil {
		return server
	}
	resolved := server
	if requested.MaximumCandidatesExamined != 0 && requested.MaximumCandidatesExamined < resolved.MaximumCandidatesExamined {
		resolved.MaximumCandidatesExamined = requested.MaximumCandidatesExamined
	}
	if requested.MaximumVectorsScored != 0 && requested.MaximumVectorsScored < resolved.MaximumVectorsScored {
		resolved.MaximumVectorsScored = requested.MaximumVectorsScored
	}
	if requested.MaximumAuthoritativeVectorBytes != 0 && requested.MaximumAuthoritativeVectorBytes < resolved.MaximumAuthoritativeVectorBytes {
		resolved.MaximumAuthoritativeVectorBytes = requested.MaximumAuthoritativeVectorBytes
	}
	return resolved
}

func markANNPartial(view *VectorReadView) {
	view.Evidence.Partial = true
	view.Evidence.Truncated = true
	generations := make(map[indexmodel.IndexGenerationID]struct{}, len(view.annSegments))
	for _, segment := range view.annSegments {
		generations[segment.generationID] = struct{}{}
	}
	for index := range view.Evidence.AccessPaths {
		if _, ok := generations[view.Evidence.AccessPaths[index].IndexGenerationID]; ok {
			view.Evidence.AccessPaths[index].Partial = true
			view.Evidence.AccessPaths[index].Truncated = true
		}
	}
}

func (m *Module) annRerankCandidateEligible(ctx context.Context, view *VectorReadView, reference retrievalmodel.EmbeddingReference) (bool, error) {
	if err := m.security.Recheck(ctx, view.Security); err != nil {
		m.setSecurityRevisionLag(1)
		return false, authorizationChanged(err)
	}
	securityRevision, err := m.population.SecurityRevision(ctx, view.Scope)
	if err != nil {
		return false, err
	}
	m.setSecurityRevisionLag(revisionDistance(securityRevision, view.SecurityRevision))
	if securityRevision != view.SecurityRevision {
		return false, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "rerank approximate candidate", "security invalidation changed before authoritative scoring", nil)
	}
	return m.population.EntitySecurityVisible(ctx, view.Scope, reference.Entity)
}

func (m *Module) finalizeSecurity(ctx context.Context, view *VectorReadView, results []retrievalmodel.SearchResult, limit uint32) ([]retrievalmodel.SearchResult, error) {
	if err := m.security.Recheck(ctx, view.Security); err != nil {
		m.setSecurityRevisionLag(1)
		return nil, authorizationChanged(err)
	}
	securityRevision, err := m.population.SecurityRevision(ctx, view.Scope)
	if err != nil {
		return nil, err
	}
	m.setSecurityRevisionLag(revisionDistance(securityRevision, view.SecurityRevision))
	if securityRevision != view.SecurityRevision {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "finalize retrieval", "security invalidation changed during execution", nil)
	}
	visible := make([]retrievalmodel.SearchResult, 0, len(results))
	for _, result := range results {
		allowed, err := m.population.EntitySecurityVisible(ctx, view.Scope, result.Entity)
		if err != nil {
			return nil, err
		}
		if allowed {
			visible = append(visible, result)
		}
	}
	if err := m.security.Recheck(ctx, view.Security); err != nil {
		m.setSecurityRevisionLag(1)
		return nil, authorizationChanged(err)
	}
	securityRevision, err = m.population.SecurityRevision(ctx, view.Scope)
	if err != nil {
		return nil, err
	}
	m.setSecurityRevisionLag(revisionDistance(securityRevision, view.SecurityRevision))
	if securityRevision != view.SecurityRevision {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "finalize retrieval", "security invalidation changed during finalization", nil)
	}
	return TopK(visible, limit), nil
}

func (m *Module) setSecurityRevisionLag(lag uint64) {
	if m != nil && m.observer != nil {
		m.observer.SetRevisionLag("retrieval", "security", lag)
	}
}

func revisionDistance(left, right uint64) uint64 {
	if left >= right {
		return left - right
	}
	return right - left
}

func authorizationChanged(err error) error {
	var retrievalErr *retrievalmodel.Error
	if errors.As(err, &retrievalErr) && retrievalErr.Reason == retrievalmodel.ReasonAuthorizationChanged {
		return err
	}
	return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "finalize retrieval", "authorization changed during execution", err)
}

func metricForType(value catalogmodel.EmbeddingType) (indexmodel.Metric, error) {
	switch value.NumericalContract.Metric {
	case catalogmodel.MetricCosine:
		return indexmodel.MetricCosine, nil
	case catalogmodel.MetricInnerProduct:
		return indexmodel.MetricInnerProduct, nil
	case catalogmodel.MetricSquaredL2:
		return indexmodel.MetricSquaredL2, nil
	default:
		return "", retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve vector metric", fmt.Sprintf("unsupported embedding metric %q", strings.TrimSpace(string(value.NumericalContract.Metric))), nil)
	}
}
