package model

import (
	"fmt"
	"time"
)

type FreshnessPolicy string

type CoveragePolicy string

type AccuracyPolicy string

type PartialResultPolicy string

const (
	FreshnessCurrentOnly FreshnessPolicy = "CURRENT_ONLY"
	FreshnessAllowStale  FreshnessPolicy = "ALLOW_STALE"

	CoverageIndexOnly        CoveragePolicy = "INDEX_ONLY"
	CoverageSnapshotComplete CoveragePolicy = "SNAPSHOT_COMPLETE"
	CoverageWaitForIndex     CoveragePolicy = "WAIT_FOR_INDEX"

	AccuracyExact       AccuracyPolicy = "EXACT"
	AccuracyApproximate AccuracyPolicy = "APPROXIMATE"
	AccuracyAuto        AccuracyPolicy = "AUTO"

	PartialResultsDisallow PartialResultPolicy = "DISALLOW"
	PartialResultsAllow    PartialResultPolicy = "ALLOW"
)

type CoverageBudget struct {
	MaximumPendingRevisionSpan        uint64
	MaximumPendingExactVectors        uint64
	MaximumFullFallbackPopulation     uint64
	MaximumAuthoritativeVectorBytes   uint64
	MaximumWorkingMemoryBytes         uint64
	MaximumWait                       time.Duration
	MaximumQueryLocalLexicalDocuments uint64
	MaximumLexicalSourceBytes         uint64
	MaximumLexicalFallbackDocuments   uint64
}

func DefaultCoverageBudget() CoverageBudget {
	return CoverageBudget{
		MaximumPendingRevisionSpan:        10_000,
		MaximumPendingExactVectors:        50_000,
		MaximumFullFallbackPopulation:     100_000,
		MaximumAuthoritativeVectorBytes:   512 << 20,
		MaximumWorkingMemoryBytes:         128 << 20,
		MaximumWait:                       2 * time.Second,
		MaximumQueryLocalLexicalDocuments: 10_000,
		MaximumLexicalSourceBytes:         64 << 20,
		MaximumLexicalFallbackDocuments:   50_000,
	}
}

func HardCoverageBudget() CoverageBudget {
	return CoverageBudget{
		MaximumPendingRevisionSpan:        100_000,
		MaximumPendingExactVectors:        200_000,
		MaximumFullFallbackPopulation:     500_000,
		MaximumAuthoritativeVectorBytes:   2 << 30,
		MaximumWorkingMemoryBytes:         512 << 20,
		MaximumWait:                       30 * time.Second,
		MaximumQueryLocalLexicalDocuments: 50_000,
		MaximumLexicalSourceBytes:         256 << 20,
		MaximumLexicalFallbackDocuments:   200_000,
	}
}

// ResolveCoverageBudget applies finite server ceilings and allows callers only
// to lower them. Server ceilings themselves may not exceed accepted hard caps.
func ResolveCoverageBudget(requested, serverCeiling *CoverageBudget) (CoverageBudget, error) {
	ceiling := overlayCoverageBudget(DefaultCoverageBudget(), serverCeiling)
	if err := validateCoverageBudget(ceiling, HardCoverageBudget(), "server"); err != nil {
		return CoverageBudget{}, err
	}
	resolved := overlayCoverageBudget(ceiling, requested)
	if requested == nil {
		return resolved, nil
	}
	if err := validateCoverageBudget(resolved, ceiling, "request"); err != nil {
		return CoverageBudget{}, err
	}
	return resolved, nil
}

func overlayCoverageBudget(base CoverageBudget, override *CoverageBudget) CoverageBudget {
	if override == nil {
		return base
	}
	if override.MaximumPendingRevisionSpan != 0 {
		base.MaximumPendingRevisionSpan = override.MaximumPendingRevisionSpan
	}
	if override.MaximumPendingExactVectors != 0 {
		base.MaximumPendingExactVectors = override.MaximumPendingExactVectors
	}
	if override.MaximumFullFallbackPopulation != 0 {
		base.MaximumFullFallbackPopulation = override.MaximumFullFallbackPopulation
	}
	if override.MaximumAuthoritativeVectorBytes != 0 {
		base.MaximumAuthoritativeVectorBytes = override.MaximumAuthoritativeVectorBytes
	}
	if override.MaximumWorkingMemoryBytes != 0 {
		base.MaximumWorkingMemoryBytes = override.MaximumWorkingMemoryBytes
	}
	if override.MaximumWait != 0 {
		base.MaximumWait = override.MaximumWait
	}
	if override.MaximumQueryLocalLexicalDocuments != 0 {
		base.MaximumQueryLocalLexicalDocuments = override.MaximumQueryLocalLexicalDocuments
	}
	if override.MaximumLexicalSourceBytes != 0 {
		base.MaximumLexicalSourceBytes = override.MaximumLexicalSourceBytes
	}
	if override.MaximumLexicalFallbackDocuments != 0 {
		base.MaximumLexicalFallbackDocuments = override.MaximumLexicalFallbackDocuments
	}
	return base
}

func validateCoverageBudget(value, maximum CoverageBudget, source string) error {
	checks := []struct {
		name    string
		value   uint64
		maximum uint64
	}{
		{"maximum pending revision span", value.MaximumPendingRevisionSpan, maximum.MaximumPendingRevisionSpan},
		{"maximum pending exact vectors", value.MaximumPendingExactVectors, maximum.MaximumPendingExactVectors},
		{"maximum full fallback population", value.MaximumFullFallbackPopulation, maximum.MaximumFullFallbackPopulation},
		{"maximum authoritative vector bytes", value.MaximumAuthoritativeVectorBytes, maximum.MaximumAuthoritativeVectorBytes},
		{"maximum working memory bytes", value.MaximumWorkingMemoryBytes, maximum.MaximumWorkingMemoryBytes},
		{"maximum query-local lexical documents", value.MaximumQueryLocalLexicalDocuments, maximum.MaximumQueryLocalLexicalDocuments},
		{"maximum lexical source bytes", value.MaximumLexicalSourceBytes, maximum.MaximumLexicalSourceBytes},
		{"maximum lexical fallback documents", value.MaximumLexicalFallbackDocuments, maximum.MaximumLexicalFallbackDocuments},
	}
	for _, check := range checks {
		if check.value == 0 || check.value > check.maximum {
			return fmt.Errorf("%s coverage budget %s must be between 1 and %d", source, check.name, check.maximum)
		}
	}
	if value.MaximumWait <= 0 || value.MaximumWait > maximum.MaximumWait {
		return fmt.Errorf("%s coverage budget maximum wait must be between 1ns and %s", source, maximum.MaximumWait)
	}
	return nil
}

type RetrievalPolicy struct {
	Freshness      FreshnessPolicy
	Coverage       CoveragePolicy
	Accuracy       AccuracyPolicy
	PartialResults PartialResultPolicy
	CoverageBudget *CoverageBudget
}

func (p RetrievalPolicy) Resolve(serverCeiling *CoverageBudget) (RetrievalPolicy, CoverageBudget, error) {
	if p.Freshness == "" {
		p.Freshness = FreshnessCurrentOnly
	}
	if p.Coverage == "" {
		p.Coverage = CoverageSnapshotComplete
	}
	if p.Accuracy == "" {
		p.Accuracy = AccuracyExact
	}
	if p.PartialResults == "" {
		p.PartialResults = PartialResultsDisallow
	}
	switch p.Freshness {
	case FreshnessCurrentOnly, FreshnessAllowStale:
	default:
		return RetrievalPolicy{}, CoverageBudget{}, NewError(ReasonInvalidArgument, "resolve retrieval policy", "freshness policy is unsupported", nil)
	}
	switch p.Coverage {
	case CoverageIndexOnly, CoverageSnapshotComplete, CoverageWaitForIndex:
	default:
		return RetrievalPolicy{}, CoverageBudget{}, NewError(ReasonInvalidArgument, "resolve retrieval policy", "coverage policy is unsupported", nil)
	}
	switch p.Accuracy {
	case AccuracyExact, AccuracyApproximate, AccuracyAuto:
	default:
		return RetrievalPolicy{}, CoverageBudget{}, NewError(ReasonInvalidArgument, "resolve retrieval policy", "accuracy policy is unsupported", nil)
	}
	switch p.PartialResults {
	case PartialResultsDisallow, PartialResultsAllow:
	default:
		return RetrievalPolicy{}, CoverageBudget{}, NewError(ReasonInvalidArgument, "resolve retrieval policy", "partial-result policy is unsupported", nil)
	}
	budget, err := ResolveCoverageBudget(p.CoverageBudget, serverCeiling)
	if err != nil {
		return RetrievalPolicy{}, CoverageBudget{}, NewError(ReasonInvalidArgument, "resolve retrieval policy", err.Error(), err)
	}
	return p, budget, nil
}

type ExecutionBudget struct {
	MaximumCandidatesExamined       uint64
	MaximumVectorsScored            uint64
	MaximumAuthoritativeVectorBytes uint64
}

func DefaultExecutionBudget() ExecutionBudget {
	return ExecutionBudget{MaximumCandidatesExamined: 50_000, MaximumVectorsScored: 100_000, MaximumAuthoritativeVectorBytes: 512 << 20}
}

func HardExecutionBudget() ExecutionBudget {
	return ExecutionBudget{MaximumCandidatesExamined: 500_000, MaximumVectorsScored: 500_000, MaximumAuthoritativeVectorBytes: 2 << 30}
}
