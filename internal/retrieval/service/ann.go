package service

import (
	"context"
	"errors"
	"sort"

	"github.com/myceldb/mycel/internal/embedding/numerical"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

const (
	minimumANNSearchEffort = 200
	maximumANNSearchEffort = 4_096
	minimumANNResultTarget = 64
	annResultOverfetch     = 8
)

func (m *Module) vectorANNSearch(ctx context.Context, view *VectorReadView, queryBytes []byte, resultLimit uint32, forceMaximumEffort bool, tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, bool, error) {
	if view == nil || tracker == nil {
		return nil, false, errors.New("approximate vector search: read view and execution tracker are required")
	}
	query, err := numerical.DecodeAndValidate(view.EmbeddingType, queryBytes)
	if err != nil {
		return nil, false, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "approximate vector search", err.Error(), err)
	}
	if len(view.annPartitions) == 0 {
		return nil, false, nil
	}
	target := uint64(resultLimit) * annResultOverfetch
	if target < minimumANNResultTarget {
		target = minimumANNResultTarget
	}
	totalVectors := uint64(0)
	maximumUint64 := ^uint64(0)
	for _, partition := range view.annPartitions {
		if partition.vectorCount > maximumUint64-totalVectors {
			totalVectors = maximumUint64
			break
		}
		totalVectors += partition.vectorCount
	}
	if target > totalVectors {
		target = totalVectors
	}
	if target > tracker.remainingCandidates() {
		target = tracker.remainingCandidates()
	}
	if target == 0 && totalVectors != 0 {
		return nil, true, nil
	}
	effort := uint64(minimumANNSearchEffort)
	if target > effort {
		effort = target
	}
	if effort > maximumANNSearchEffort {
		effort = maximumANNSearchEffort
	}

	reservedExactCandidates := uint64(0)
	if count, _ := view.FlatBaseCandidates.Count(); count <= ^uint64(0)-reservedExactCandidates {
		reservedExactCandidates += count
	}
	if count, _ := view.PendingCandidates.Count(); count <= ^uint64(0)-reservedExactCandidates {
		reservedExactCandidates += count
	} else {
		reservedExactCandidates = ^uint64(0)
	}
	candidates := make(map[string]retrievalmodel.ScoredCandidate)
	truncated := false
	for {
		if err := m.recheckBeforeANNTraversal(ctx, view); err != nil {
			return nil, truncated, err
		}
		previousCount := len(candidates)
		for _, partition := range view.annPartitions {
			remaining := tracker.remainingCandidates()
			if remaining <= reservedExactCandidates {
				truncated = true
				break
			}
			remaining -= reservedExactCandidates
			partitionTarget := target
			if partitionTarget > partition.vectorCount {
				partitionTarget = partition.vectorCount
			}
			if partitionTarget > remaining {
				partitionTarget = remaining
			}
			if partitionTarget == 0 {
				continue
			}
			maximumCandidates := remaining
			var visibilityErr error
			authorized := func(id string) bool {
				reference, ok := view.TraversalReferences[id]
				if !ok || visibilityErr != nil {
					return false
				}
				allowed, checkErr := m.population.EntitySecurityVisible(ctx, view.Scope, reference.Entity)
				if checkErr != nil {
					visibilityErr = checkErr
					return false
				}
				return allowed
			}
			eligible := func(id string) bool {
				if _, ok := view.References[id]; !ok {
					return false
				}
				return authorized(id)
			}
			result, searchErr := partition.handle.HNSWReader().Search(query, indexhnsw.SearchOptions{
				Limit:             int(partitionTarget),
				Effort:            int(effort),
				MaximumCandidates: maximumCandidates,
				Authorize:         authorized,
				Eligible:          eligible,
			})
			if searchErr != nil {
				if errors.Is(searchErr, context.Canceled) || errors.Is(searchErr, context.DeadlineExceeded) {
					return nil, truncated, searchErr
				}
				return nil, truncated, retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "approximate vector search", "HNSW generation search failed", searchErr)
			}
			if err := tracker.examineCandidates(result.Examined); err != nil {
				return nil, truncated, err
			}
			if visibilityErr != nil {
				return nil, truncated, visibilityErr
			}
			truncated = truncated || result.Truncated
			for _, candidate := range result.Candidates {
				candidates[candidate.ID] = retrievalmodel.ScoredCandidate{EmbeddingID: candidate.ID, Score: candidate.Score}
				view.CandidateGeneration[candidate.ID] = partition.generationID
			}
		}
		if truncated || (!forceMaximumEffort && annEntityCount(candidates, view) >= int(resultLimit)) || effort >= maximumANNSearchEffort || target >= totalVectors {
			break
		}
		if len(candidates) == previousCount && effort >= totalVectors {
			break
		}
		effort *= 2
		if effort > maximumANNSearchEffort {
			effort = maximumANNSearchEffort
		}
		target *= 2
		if target > totalVectors {
			target = totalVectors
		}
	}
	out := make([]retrievalmodel.ScoredCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		out = append(out, candidate)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].EmbeddingID < out[j].EmbeddingID })
	return out, truncated, nil
}

func (m *Module) recheckBeforeANNTraversal(ctx context.Context, view *VectorReadView) error {
	if err := m.security.Recheck(ctx, view.Security); err != nil {
		return authorizationChanged(err)
	}
	revision, err := m.population.SecurityRevision(ctx, view.Scope)
	if err != nil {
		return err
	}
	if revision != view.SecurityRevision {
		return retrievalmodel.NewError(retrievalmodel.ReasonAuthorizationChanged, "approximate vector search", "security invalidation changed before ANN traversal", nil)
	}
	return nil
}

func annEntityCount(candidates map[string]retrievalmodel.ScoredCandidate, view *VectorReadView) int {
	entities := make(map[string]struct{})
	for id := range candidates {
		if reference, ok := view.References[id]; ok {
			entities[reference.Entity.Key()] = struct{}{}
		}
	}
	for _, set := range []*retrievalmodel.SortedCandidateSet{view.FlatBaseCandidates, view.PendingCandidates} {
		if set == nil {
			continue
		}
		iterator := set.Iterator()
		for id, ok := iterator.Next(); ok; id, ok = iterator.Next() {
			if reference, exists := view.References[string(id)]; exists {
				entities[reference.Entity.Key()] = struct{}{}
			}
		}
	}
	return len(entities)
}
