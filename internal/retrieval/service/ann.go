package service

import (
	"context"
	"errors"
	"sort"
	"sync"

	"github.com/myceldb/mycel/internal/embedding/numerical"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

const (
	minimumANNSearchEffort              = 200
	maximumANNSearchEffort              = 4_096
	minimumANNResultTarget              = 64
	annResultOverfetch                  = 8
	maximumConcurrentANNSegmentSearches = 8
	maximumProgressiveANNSegments       = 12
)

type annSegmentSearchJob struct {
	segment           vectorANNSegment
	limit             int
	effort            int
	maximumCandidates uint64
}

type annSegmentSearchOutcome struct {
	result        indexhnsw.SearchResult
	visibilityErr error
	searchErr     error
}

func (m *Module) vectorANNSearch(ctx context.Context, view *VectorReadView, queryBytes []byte, resultLimit uint32, forceMaximumEffort bool, tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, bool, error) {
	if view == nil || tracker == nil {
		return nil, false, errors.New("approximate vector search: read view and execution tracker are required")
	}
	query, err := numerical.DecodeAndValidate(view.EmbeddingType, queryBytes)
	if err != nil {
		return nil, false, retrievalmodel.NewError(retrievalmodel.ReasonInvalidArgument, "approximate vector search", err.Error(), err)
	}
	if len(view.annSegments) == 0 {
		return nil, false, nil
	}
	if m.annRuntime.ExactFilteredCandidateThreshold != 0 {
		candidates, selected, err := m.exactFilteredANNCandidates(ctx, view, tracker)
		if err != nil {
			return nil, false, err
		}
		if selected {
			view.Evidence.AchievedPolicy.Accuracy = retrievalmodel.AccuracyExact
			return candidates, false, nil
		}
	}
	target := uint64(resultLimit) * annResultOverfetch
	if target < minimumANNResultTarget {
		target = minimumANNResultTarget
	}
	totalVectors := uint64(0)
	maximumUint64 := ^uint64(0)
	for _, segment := range view.annSegments {
		if segment.vectorCount > maximumUint64-totalVectors {
			totalVectors = maximumUint64
			break
		}
		totalVectors += segment.vectorCount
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
	fullEffort := uint64(m.annRuntime.minimumSearchEffort(view.Version.VectorConfiguration.Metric))
	if target > fullEffort {
		fullEffort = target
	}
	if fullEffort > uint64(m.annRuntime.MaximumSearchEffort) {
		fullEffort = uint64(m.annRuntime.MaximumSearchEffort)
	}
	effort := fullEffort
	segments := view.annSegments
	progressiveInitialPass := m.annRuntime.ProgressiveSegmentSearch && len(segments) > maximumProgressiveANNSegments && fullEffort > uint64(m.annRuntime.MinimumSearchEffort)
	if progressiveInitialPass {
		effort = uint64(m.annRuntime.MinimumSearchEffort)
	}

	reservedExactCandidates := exactCandidateReservation(view)
	candidates := make(map[string]retrievalmodel.ScoredCandidate)
	truncated := false
	for {
		if err := m.recheckBeforeANNTraversal(ctx, view); err != nil {
			return nil, truncated, err
		}
		remaining := tracker.remainingCandidates()
		if remaining <= reservedExactCandidates {
			truncated = totalVectors != 0
			break
		}
		annBudget := remaining - reservedExactCandidates
		jobs := make([]annSegmentSearchJob, 0, len(segments))
		for _, segment := range segments {
			segmentTarget := target
			if segmentTarget > segment.vectorCount {
				segmentTarget = segment.vectorCount
			}
			if segmentTarget > effort {
				segmentTarget = effort
			}
			if segmentTarget == 0 {
				continue
			}
			jobs = append(jobs, annSegmentSearchJob{segment: segment, limit: int(segmentTarget), effort: int(effort)})
		}
		if len(jobs) == 0 {
			break
		}
		budgets := allocateANNSegmentBudgets(annBudget, len(jobs))
		skippedSegment := false
		for index := range jobs {
			jobs[index].maximumCandidates = budgets[index]
			if budgets[index] == 0 {
				skippedSegment = true
				continue
			}
			if uint64(jobs[index].limit) > budgets[index] {
				jobs[index].limit = int(budgets[index])
			}
		}
		previousCount := len(candidates)
		outcomes := m.searchANNSegments(ctx, view, query, jobs)
		for _, outcome := range outcomes {
			if outcome.visibilityErr != nil {
				return nil, truncated, outcome.visibilityErr
			}
		}
		for _, outcome := range outcomes {
			if outcome.searchErr == nil {
				continue
			}
			if errors.Is(outcome.searchErr, context.Canceled) || errors.Is(outcome.searchErr, context.DeadlineExceeded) {
				return nil, truncated, outcome.searchErr
			}
			return nil, truncated, retrievalmodel.NewError(retrievalmodel.ReasonIndexGenerationLost, "approximate vector search", "HNSW generation search failed", outcome.searchErr)
		}
		truncated = truncated || skippedSegment
		for jobIndex, outcome := range outcomes {
			if jobs[jobIndex].maximumCandidates == 0 {
				continue
			}
			if err := tracker.examineCandidates(outcome.result.Examined); err != nil {
				return nil, truncated, err
			}
			truncated = truncated || outcome.result.Truncated
			for _, candidate := range outcome.result.Candidates {
				candidates[candidate.ID] = retrievalmodel.ScoredCandidate{EmbeddingID: candidate.ID, Score: candidate.Score}
				view.CandidateGeneration[candidate.ID] = jobs[jobIndex].segment.generationID
			}
		}
		if progressiveInitialPass {
			if truncated {
				break
			}
			segments = selectProgressiveANNSegments(jobs, outcomes, maximumProgressiveANNSegments)
			progressiveInitialPass = false
			effort = fullEffort
			if len(segments) == 0 {
				break
			}
			continue
		}
		if truncated || (!forceMaximumEffort && annEntityCount(candidates, view) >= int(resultLimit)) || effort >= uint64(m.annRuntime.MaximumSearchEffort) || target >= totalVectors {
			break
		}
		if len(candidates) == previousCount && effort >= totalVectors {
			break
		}
		effort *= 2
		if effort > uint64(m.annRuntime.MaximumSearchEffort) {
			effort = uint64(m.annRuntime.MaximumSearchEffort)
		}
		if target > totalVectors/2 {
			target = totalVectors
		} else {
			target *= 2
		}
	}
	out := make([]retrievalmodel.ScoredCandidate, 0, len(candidates))
	for _, candidate := range candidates {
		out = append(out, candidate)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].EmbeddingID < out[j].EmbeddingID })
	return out, truncated, nil
}

func (m *Module) exactFilteredANNCandidates(ctx context.Context, view *VectorReadView, tracker *executionTracker) ([]retrievalmodel.ScoredCandidate, bool, error) {
	threshold := m.annRuntime.ExactFilteredCandidateThreshold
	if threshold == 0 || uint64(len(view.References)) > threshold {
		return nil, false, nil
	}
	annGenerations := make(map[indexmodel.IndexGenerationID]struct{}, len(view.annSegments))
	for _, segment := range view.annSegments {
		annGenerations[segment.generationID] = struct{}{}
	}
	ids := make([]string, 0, len(view.References))
	for id := range view.References {
		if _, ok := annGenerations[view.CandidateGeneration[id]]; ok {
			ids = append(ids, id)
		}
	}
	if uint64(len(ids)) > threshold {
		return nil, false, nil
	}
	reserved := exactCandidateReservation(view)
	remaining := tracker.remainingCandidates()
	if remaining <= reserved || uint64(len(ids)) > remaining-reserved {
		return nil, false, nil
	}
	if err := m.recheckBeforeANNTraversal(ctx, view); err != nil {
		return nil, false, err
	}
	sort.Strings(ids)
	out := make([]retrievalmodel.ScoredCandidate, 0, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		reference := view.References[id]
		visible, err := m.population.EntitySecurityVisible(ctx, view.Scope, reference.Entity)
		if err != nil {
			return nil, false, err
		}
		if !visible {
			continue
		}
		out = append(out, retrievalmodel.ScoredCandidate{EmbeddingID: id})
	}
	if err := tracker.examineCandidates(uint64(len(out))); err != nil {
		return nil, false, err
	}
	return out, true, nil
}

func exactCandidateReservation(view *VectorReadView) uint64 {
	reserved := uint64(0)
	for _, set := range []*retrievalmodel.SortedCandidateSet{view.FlatBaseCandidates, view.PendingCandidates} {
		count, _ := set.Count()
		if count > ^uint64(0)-reserved {
			return ^uint64(0)
		}
		reserved += count
	}
	return reserved
}

func allocateANNSegmentBudgets(total uint64, count int) []uint64 {
	budgets := make([]uint64, count)
	if count == 0 || total == 0 {
		return budgets
	}
	base := total / uint64(count)
	remainder := total % uint64(count)
	for index := range budgets {
		budgets[index] = base
		if uint64(index) < remainder {
			budgets[index]++
		}
	}
	return budgets
}

func selectProgressiveANNSegments(jobs []annSegmentSearchJob, outcomes []annSegmentSearchOutcome, maximum int) []vectorANNSegment {
	if maximum <= 0 || len(jobs) == 0 || len(jobs) != len(outcomes) {
		return nil
	}
	type rankedSegment struct {
		segment      vectorANNSegment
		hasCandidate bool
		bestScore    float64
	}
	ranked := make([]rankedSegment, len(jobs))
	for index := range jobs {
		ranked[index].segment = jobs[index].segment
		if len(outcomes[index].result.Candidates) != 0 {
			ranked[index].hasCandidate = true
			ranked[index].bestScore = outcomes[index].result.Candidates[0].Score
		}
	}
	sort.Slice(ranked, func(left, right int) bool {
		if ranked[left].hasCandidate != ranked[right].hasCandidate {
			return ranked[left].hasCandidate
		}
		if ranked[left].bestScore != ranked[right].bestScore {
			return ranked[left].bestScore > ranked[right].bestScore
		}
		if ranked[left].segment.generationID != ranked[right].segment.generationID {
			return ranked[left].segment.generationID < ranked[right].segment.generationID
		}
		return ranked[left].segment.segmentOrdinal < ranked[right].segment.segmentOrdinal
	})
	if len(ranked) > maximum {
		ranked = ranked[:maximum]
	}
	segments := make([]vectorANNSegment, len(ranked))
	for index := range ranked {
		segments[index] = ranked[index].segment
	}
	return segments
}

func (m *Module) searchANNSegments(ctx context.Context, view *VectorReadView, query []float32, jobs []annSegmentSearchJob) []annSegmentSearchOutcome {
	outcomes := make([]annSegmentSearchOutcome, len(jobs))
	active := 0
	for _, job := range jobs {
		if job.maximumCandidates != 0 {
			active++
		}
	}
	if active == 0 {
		return outcomes
	}
	workerCount := active
	if workerCount > maximumConcurrentANNSegmentSearches {
		workerCount = maximumConcurrentANNSegmentSearches
	}
	work := make(chan int)
	var wait sync.WaitGroup
	wait.Add(workerCount)
	for worker := 0; worker < workerCount; worker++ {
		go func() {
			defer wait.Done()
			for index := range work {
				job := jobs[index]
				if err := ctx.Err(); err != nil {
					outcomes[index].searchErr = err
					continue
				}
				searchCtx, cancel := context.WithCancel(ctx)
				var visibilityErr error
				authorized := func(id string) bool {
					reference, ok := view.TraversalReferences[id]
					if !ok || visibilityErr != nil {
						return false
					}
					allowed, err := m.population.EntitySecurityVisible(searchCtx, view.Scope, reference.Entity)
					if err != nil {
						visibilityErr = err
						cancel()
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
				result, searchErr := job.segment.reader.SearchContext(searchCtx, query, indexhnsw.SearchOptions{
					Limit: job.limit, Effort: job.effort, MaximumCandidates: job.maximumCandidates,
					Authorize: authorized, Eligible: eligible,
				})
				cancel()
				outcomes[index] = annSegmentSearchOutcome{result: result, visibilityErr: visibilityErr, searchErr: searchErr}
			}
		}()
	}
	for index, job := range jobs {
		if job.maximumCandidates != 0 {
			work <- index
		}
	}
	close(work)
	wait.Wait()
	return outcomes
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
