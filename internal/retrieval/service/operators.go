package service

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
	"github.com/myceldb/mycel/internal/embedding/numerical"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type executionTracker struct {
	limits retrievalmodel.ExecutionBudget
	stats  retrievalmodel.ExecutionStatistics
}

func newExecutionTracker(limits retrievalmodel.ExecutionBudget) (*executionTracker, error) {
	hard := retrievalmodel.HardExecutionBudget()
	if limits.MaximumCandidatesExamined == 0 || limits.MaximumCandidatesExamined > hard.MaximumCandidatesExamined ||
		limits.MaximumVectorsScored == 0 || limits.MaximumVectorsScored > hard.MaximumVectorsScored ||
		limits.MaximumAuthoritativeVectorBytes == 0 || limits.MaximumAuthoritativeVectorBytes > hard.MaximumAuthoritativeVectorBytes {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "configure retrieval execution", "execution budget is outside accepted bounds", nil)
	}
	return &executionTracker{limits: limits}, nil
}

func (t *executionTracker) examineCandidate() error {
	return t.examineCandidates(1)
}

func (t *executionTracker) examineCandidates(count uint64) error {
	if count > t.limits.MaximumCandidatesExamined-t.stats.CandidatesExamined {
		return retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "examine retrieval candidate", "candidate examination limit exceeded", nil)
	}
	t.stats.CandidatesExamined += count
	return nil
}

func (t *executionTracker) remainingCandidates() uint64 {
	return t.limits.MaximumCandidatesExamined - t.stats.CandidatesExamined
}

func (t *executionTracker) scoreVector(bytes uint64) error {
	if t.stats.VectorsScored >= t.limits.MaximumVectorsScored {
		return retrievalmodel.NewError(retrievalmodel.ReasonQueryResourceLimitExceeded, "score authoritative vector", "vector scoring limit exceeded", nil)
	}
	if bytes > t.limits.MaximumAuthoritativeVectorBytes-t.stats.AuthoritativeVectorBytesRead {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeVectorBytesLimitExceeded, "score authoritative vector", "authoritative vector byte limit exceeded", nil)
	}
	t.stats.VectorsScored++
	t.stats.AuthoritativeVectorBytesRead += bytes
	return nil
}

// ResolveEmbeddings maps entity candidates to compatible embedding identities
// while preserving the fixed snapshot and security binding.
func ResolveEmbeddings(entities retrievalmodel.CandidateSet, references map[string]retrievalmodel.EmbeddingReference) (*retrievalmodel.SortedCandidateSet, error) {
	if entities == nil || entities.Binding().IdentityDomain != retrievalmodel.IdentityDomainEntity {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "resolve embeddings", "entity candidate set is required", nil)
	}
	values := make([]retrievalmodel.CandidateID, 0)
	for id, reference := range references {
		if entities.Contains(retrievalmodel.CandidateID(reference.Entity.Key())) {
			values = append(values, retrievalmodel.CandidateID(id))
		}
	}
	binding := entities.Binding()
	binding.IdentityDomain = retrievalmodel.IdentityDomainEmbedding
	return retrievalmodel.NewCandidateSet(binding, values)
}

// VectorExactSearch scores every supplied eligible embedding from authoritative
// canonical Float32 bytes. Threshold comparison is inclusive.
func VectorExactSearch(ctx context.Context, candidates retrievalmodel.CandidateSet, references map[string]retrievalmodel.EmbeddingReference, vectors VectorReadHandle, embeddingType catalogmodel.EmbeddingType, query []byte, minimumScore *float64, evidence func(retrievalmodel.EmbeddingReference, numerical.Score) retrievalmodel.VectorEvidence, tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, error) {
	if candidates == nil || candidates.Binding().IdentityDomain != retrievalmodel.IdentityDomainEmbedding {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "exact vector search", "embedding candidate set is required", nil)
	}
	if vectors == nil {
		return nil, errors.New("exact vector search: vector read handle is required")
	}
	if minimumScore != nil && (math.IsNaN(*minimumScore) || math.IsInf(*minimumScore, 0)) {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "exact vector search", "minimum score must be finite", nil)
	}
	scorer, err := numerical.NewCanonicalScorer(embeddingType, query)
	if err != nil {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "exact vector search", err.Error(), err)
	}
	out := make([]retrievalmodel.ScoredCandidate, 0)
	iterator := candidates.Iterator()
	for id, ok := iterator.Next(); ok; id, ok = iterator.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if tracker != nil {
			if err := tracker.examineCandidate(); err != nil {
				return nil, err
			}
		}
		reference, ok := references[string(id)]
		if !ok {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "exact vector search", "candidate metadata is unavailable", nil)
		}
		vector, err := vectors.Get(embeddingmodel.EmbeddingID(id))
		if err != nil {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "exact vector search", "authoritative vector is unavailable", err)
		}
		if tracker != nil {
			if err := tracker.scoreVector(uint64(len(vector))); err != nil {
				return nil, err
			}
		}
		score, err := scorer.Score(vector)
		if err != nil {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "exact vector search", "authoritative vector violates its immutable numerical contract", err)
		}
		if minimumScore != nil && score.RelevanceScore < *minimumScore {
			continue
		}
		freshness := reference.Freshness
		if freshness == "" {
			freshness = derivedmodel.FreshnessCurrent
		}
		item := retrievalmodel.ScoredCandidate{EmbeddingID: string(id), Entity: reference.Entity, Score: score.RelevanceScore, Freshness: freshness}
		if evidence != nil {
			item.Evidence = evidence(reference, score)
		}
		out = append(out, item)
	}
	return out, nil
}

func VectorDeltaSearch(ctx context.Context, candidates retrievalmodel.CandidateSet, references map[string]retrievalmodel.EmbeddingReference, vectors VectorReadHandle, embeddingType catalogmodel.EmbeddingType, query []byte, minimumScore *float64, evidence func(retrievalmodel.EmbeddingReference, numerical.Score) retrievalmodel.VectorEvidence, tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, error) {
	return VectorExactSearch(ctx, candidates, references, vectors, embeddingType, query, minimumScore, evidence, tracker)
}

// VectorRerank recomputes candidate scores from authoritative vectors rather
// than trusting index-local or previous approximate scores.
func VectorRerank(ctx context.Context, candidates []retrievalmodel.ScoredCandidate, references map[string]retrievalmodel.EmbeddingReference, vectors VectorReadHandle, embeddingType catalogmodel.EmbeddingType, query []byte, minimumScore *float64, evidence func(retrievalmodel.EmbeddingReference, numerical.Score) retrievalmodel.VectorEvidence, tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, error) {
	return vectorRerank(ctx, candidates, references, vectors, embeddingType, query, minimumScore, evidence, tracker, nil, true)
}

func vectorRerankDiscovered(ctx context.Context, candidates []retrievalmodel.ScoredCandidate, references map[string]retrievalmodel.EmbeddingReference, vectors VectorReadHandle, embeddingType catalogmodel.EmbeddingType, query []byte, minimumScore *float64, evidence func(retrievalmodel.EmbeddingReference, numerical.Score) retrievalmodel.VectorEvidence, eligible func(context.Context, retrievalmodel.EmbeddingReference) (bool, error), tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, error) {
	return vectorRerank(ctx, candidates, references, vectors, embeddingType, query, minimumScore, evidence, tracker, eligible, false)
}

func vectorRerank(ctx context.Context, candidates []retrievalmodel.ScoredCandidate, references map[string]retrievalmodel.EmbeddingReference, vectors VectorReadHandle, embeddingType catalogmodel.EmbeddingType, query []byte, minimumScore *float64, evidence func(retrievalmodel.EmbeddingReference, numerical.Score) retrievalmodel.VectorEvidence, tracker *executionTracker, eligible func(context.Context, retrievalmodel.EmbeddingReference) (bool, error), countCandidates bool) ([]retrievalmodel.ScoredCandidate, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	if vectors == nil {
		return nil, errors.New("rerank vectors: vector read handle is required")
	}
	scorer, err := numerical.NewCanonicalScorer(embeddingType, query)
	if err != nil {
		return nil, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "rerank vectors", err.Error(), err)
	}
	out := make([]retrievalmodel.ScoredCandidate, 0, len(candidates))
	seen := map[string]struct{}{}
	for _, candidate := range candidates {
		if _, duplicate := seen[candidate.EmbeddingID]; duplicate {
			continue
		}
		seen[candidate.EmbeddingID] = struct{}{}
		reference, ok := references[candidate.EmbeddingID]
		if !ok {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "rerank vectors", "candidate metadata is unavailable", nil)
		}
		if eligible != nil {
			allowed, err := eligible(ctx, reference)
			if err != nil {
				return nil, err
			}
			if !allowed {
				continue
			}
		}
		vector, err := vectors.Get(embeddingmodel.EmbeddingID(candidate.EmbeddingID))
		if err != nil {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "rerank vectors", "authoritative vector is unavailable", err)
		}
		if tracker != nil {
			if countCandidates {
				if err := tracker.examineCandidate(); err != nil {
					return nil, err
				}
			}
			if err := tracker.scoreVector(uint64(len(vector))); err != nil {
				return nil, err
			}
		}
		score, err := scorer.Score(vector)
		if err != nil {
			return nil, retrievalmodel.NewError(retrievalmodel.ReasonAuthoritativeStorageCorrupt, "rerank vectors", "authoritative vector violates its immutable numerical contract", err)
		}
		if minimumScore != nil && score.RelevanceScore < *minimumScore {
			continue
		}
		candidate.Score = score.RelevanceScore
		candidate.Entity = reference.Entity
		candidate.Freshness = reference.Freshness
		if candidate.Freshness == "" {
			candidate.Freshness = derivedmodel.FreshnessCurrent
		}
		if evidence != nil {
			candidate.Evidence = evidence(reference, score)
		}
		out = append(out, candidate)
	}
	return out, nil
}

// EntityAggregate uses maximum similarity per entity and preserves stable
// embedding evidence order.
func EntityAggregate(candidates []retrievalmodel.ScoredCandidate) ([]retrievalmodel.SearchResult, error) {
	type aggregate struct {
		entity    retrievalmodel.EntityRef
		score     float64
		freshness derivedmodel.Freshness
		evidence  []retrievalmodel.VectorEvidence
		set       bool
	}
	groups := make(map[string]*aggregate)
	for _, candidate := range candidates {
		if err := candidate.Entity.Validate(); err != nil {
			return nil, fmt.Errorf("aggregate vector candidates: %w", err)
		}
		key := candidate.Entity.Key()
		group := groups[key]
		if group == nil {
			group = &aggregate{entity: candidate.Entity}
			groups[key] = group
		}
		if !group.set || candidate.Score > group.score || (candidate.Score == group.score && candidate.Freshness == derivedmodel.FreshnessCurrent && group.freshness != derivedmodel.FreshnessCurrent) {
			group.score = candidate.Score
			group.freshness = candidate.Freshness
			group.set = true
		}
		group.evidence = append(group.evidence, candidate.Evidence)
	}
	out := make([]retrievalmodel.SearchResult, 0, len(groups))
	for _, group := range groups {
		sort.Slice(group.evidence, func(i, j int) bool { return group.evidence[i].EmbeddingID < group.evidence[j].EmbeddingID })
		out = append(out, retrievalmodel.SearchResult{Entity: group.entity, Score: group.score, Freshness: group.freshness, Evidence: group.evidence})
	}
	return out, nil
}

// TopK applies deterministic score-descending, entity-identity-ascending order.
func TopK(results []retrievalmodel.SearchResult, limit uint32) []retrievalmodel.SearchResult {
	out := append([]retrievalmodel.SearchResult(nil), results...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score == out[j].Score {
			return out[i].Entity.Key() < out[j].Entity.Key()
		}
		return out[i].Score > out[j].Score
	})
	if limit != 0 && uint32(len(out)) > limit {
		out = out[:limit]
	}
	for index := range out {
		out[index].Rank = uint32(index + 1)
	}
	return out
}
