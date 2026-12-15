package hnsw

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

const (
	annReleaseCorrectiveDiagnosticEnv       = "MYCEL_ANN_RELEASE_CORRECTIVE_DIAGNOSTIC"
	annReleaseCorrectiveRequireQualifiedEnv = "MYCEL_ANN_RELEASE_CORRECTIVE_REQUIRE_QUALIFIED"
)

type releaseCorrectiveStrategy struct {
	ID                      string `json:"id"`
	InitialEffort           int    `json:"initial_effort"`
	DeepEffort              int    `json:"deep_effort"`
	MaximumDeepenedSegments int    `json:"maximum_deepened_segments"`
	ExactFilteredThreshold  int    `json:"exact_filtered_candidate_threshold"`
}

type releaseCorrectiveSegmentEvidence struct {
	Ordinal          int    `json:"ordinal"`
	InitialSearches  int    `json:"initial_searches"`
	InitialExamined  uint64 `json:"initial_examined"`
	InitialTruncated int    `json:"initial_truncated"`
	DeepSearches     int    `json:"deep_searches"`
	DeepExamined     uint64 `json:"deep_examined"`
	DeepTruncated    int    `json:"deep_truncated"`
}

type releaseCorrectiveResult struct {
	Strategy   releaseCorrectiveStrategy           `json:"strategy"`
	Recall     []tuningRecallEvidence              `json:"recall"`
	Latency    tuningLatencyEvidence               `json:"latency"`
	Candidates tuningCandidateEvidence             `json:"candidates"`
	Segments   []releaseCorrectiveSegmentEvidence  `json:"segments"`
	Routing    []releaseProgressiveRoutingEvidence `json:"routing"`
	Qualified  bool                                `json:"qualified"`
}

type releaseCorrectiveEvidence struct {
	SchemaVersion            int                              `json:"schema_version"`
	DatasetID                string                           `json:"dataset_id"`
	DatasetSHA256            string                           `json:"dataset_sha256"`
	GroundTruthSHA256        string                           `json:"ground_truth_sha256"`
	SourceRevision           string                           `json:"source_revision"`
	SourceClean              bool                             `json:"source_clean"`
	GOOS                     string                           `json:"goos"`
	GOARCH                   string                           `json:"goarch"`
	GoVersion                string                           `json:"go_version"`
	LogicalCPUs              int                              `json:"logical_cpus"`
	Population               int                              `json:"population"`
	Dimensions               int                              `json:"dimensions"`
	Metric                   string                           `json:"metric"`
	SegmentEntries           int                              `json:"segment_entries"`
	SegmentCount             int                              `json:"segment_count"`
	CandidateBudget          uint64                           `json:"candidate_budget"`
	BuildNanoseconds         int64                            `json:"build_nanoseconds"`
	WriteNanoseconds         int64                            `json:"write_nanoseconds"`
	OpenNanoseconds          int64                            `json:"open_nanoseconds"`
	ArtifactBytes            uint64                           `json:"artifact_bytes"`
	ArtifactSHA256           string                           `json:"artifact_sha256"`
	VectorSectionBytes       uint64                           `json:"vector_section_bytes"`
	MaximumMappedSearchBytes uint64                           `json:"maximum_mapped_search_bytes"`
	MinimumRecallAt10        float64                          `json:"minimum_recall_at_10"`
	MaximumP95Nanoseconds    int64                            `json:"maximum_p95_nanoseconds"`
	SegmentCoverage          []releaseSegmentCoverageEvidence `json:"segment_coverage"`
	Results                  []releaseCorrectiveResult        `json:"results"`
}

type correctiveSegmentPassOutcome struct {
	ordinal int
	result  SearchResult
	err     error
}

type correctiveSegmentSearchEvidence struct {
	ordinal   int
	initial   bool
	examined  uint64
	truncated bool
}

type correctiveSegmentSearchResult struct {
	SearchResult
	segments []correctiveSegmentSearchEvidence
}

func TestCorrectiveParameterMatrixSearchBoundsProgressiveDeepening(t *testing.T) {
	entries := make([]Entry, 16)
	for index := range entries {
		entries[index] = Entry{ID: fmt.Sprintf("00000000-0000-0000-0000-%012d", index+1), Vector: []float32{float32(index + 1), 1}}
	}
	configuration := DefaultConfiguration(2, indexmodel.MetricInnerProduct)
	configuration.MaximumConnections = 4
	configuration.ConstructionEffort = 16
	matrix := parameterMatrixConfiguration{configuration: configuration.Normalized(), segmentEntries: 1, candidateBudget: 100}
	index, _, _, _, err := buildParameterMatrixIndex(context.Background(), t.TempDir(), entries, matrix)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()
	strategy := releaseCorrectiveStrategy{ID: "test", InitialEffort: 4, DeepEffort: 8, MaximumDeepenedSegments: 2}
	result, err := searchCorrectiveParameterMatrixSegments(context.Background(), index.readers, 100, []float32{1, 0}, strategy, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Truncated || result.Examined != 18 || len(result.Candidates) != 16 || len(result.segments) != 18 {
		t.Fatalf("corrective search result = %+v segments=%+v", result.SearchResult, result.segments)
	}
	deep := 0
	for _, segment := range result.segments {
		if !segment.initial {
			deep++
		}
	}
	if deep != 2 {
		t.Fatalf("deepened segments = %d, want 2", deep)
	}
}

func TestControlledANNReleaseCorrectiveDiagnostic(t *testing.T) {
	if os.Getenv(annReleaseCorrectiveDiagnosticEnv) != "1" {
		t.Skip("set MYCEL_ANN_RELEASE_CORRECTIVE_DIAGNOSTIC=1 on an isolated release-qualification host")
	}
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	preflight, err := annReleasePreflight(t, root)
	if err != nil {
		t.Fatal(err)
	}
	contract, err := annqual.LoadContract(filepath.Join(root, "internal", "search", "reference", "testdata", "ann_qualification_contract_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	spec, ok := qualificationDataset(contract, "ann-stress-random-ip-1m-768-v1")
	if !ok || spec.Scale != annqual.ScaleRelease {
		t.Fatal("release corrective stress dataset is unavailable")
	}
	truthPath := filepath.Join(root, "internal", "search", "reference", "testdata", spec.GroundTruthFile)
	truth, err := annqual.LoadGroundTruth(truthPath)
	if err != nil {
		t.Fatal(err)
	}
	groundTruthDigest, err := annqual.FileSHA256(truthPath)
	if err != nil {
		t.Fatal(err)
	}
	dataset, err := annqual.Generate(spec)
	if err != nil {
		t.Fatal(err)
	}
	if dataset.SHA256 != spec.DatasetSHA256 || truth.DatasetSHA256 != dataset.SHA256 || groundTruthDigest != spec.GroundTruthSHA256 {
		t.Fatal("release corrective dataset or ground truth digest mismatch")
	}
	entries, indexByID := qualificationEntries(dataset.Population)
	sort.Slice(entries, func(left, right int) bool { return entries[left].ID < entries[right].ID })
	matrix := selectedReleaseMatrix(spec)
	segmentByIndex, err := parameterMatrixSegmentByPopulationIndex(entries, indexByID, matrix.segmentEntries)
	if err != nil {
		t.Fatal(err)
	}
	segmentCoverage, err := summarizeReleaseSegmentCoverage(truth, segmentByIndex, 10)
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := t.Deadline()
	runCtx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	index, buildElapsed, writeElapsed, openElapsed, err := buildParameterMatrixIndex(runCtx, t.TempDir(), entries, matrix)
	if err != nil {
		t.Fatal(err)
	}
	defer index.Close()

	strategies := []releaseCorrectiveStrategy{
		{ID: "progressive-p200-d12-xf2048", InitialEffort: 200, DeepEffort: 1_600, MaximumDeepenedSegments: 12, ExactFilteredThreshold: 2_048},
		{ID: "progressive-p64-d8-xf10000", InitialEffort: 64, DeepEffort: 1_600, MaximumDeepenedSegments: 8, ExactFilteredThreshold: 10_000},
		{ID: "progressive-p64-d12-xf10000", InitialEffort: 64, DeepEffort: 1_600, MaximumDeepenedSegments: 12, ExactFilteredThreshold: 10_000},
		{ID: "progressive-p128-d8-xf10000", InitialEffort: 128, DeepEffort: 1_600, MaximumDeepenedSegments: 8, ExactFilteredThreshold: 10_000},
		{ID: "progressive-p128-d12-xf10000", InitialEffort: 128, DeepEffort: 1_600, MaximumDeepenedSegments: 12, ExactFilteredThreshold: 10_000},
		{ID: "progressive-p200-d8-xf10000", InitialEffort: 200, DeepEffort: 1_600, MaximumDeepenedSegments: 8, ExactFilteredThreshold: 10_000},
		{ID: "progressive-p200-d12-xf10000", InitialEffort: 200, DeepEffort: 1_600, MaximumDeepenedSegments: 12, ExactFilteredThreshold: 10_000},
	}
	results := make([]releaseCorrectiveResult, 0, len(strategies))
	qualified := false
	for _, strategy := range strategies {
		result := evaluateReleaseCorrectiveStrategy(t, runCtx, index, matrix.candidateBudget, strategy, spec, dataset, truth, indexByID, segmentByIndex, contract.MinimumRecallAt10)
		results = append(results, result)
		qualified = qualified || result.Qualified
	}
	evidence := releaseCorrectiveEvidence{
		SchemaVersion: 1, DatasetID: spec.ID, DatasetSHA256: dataset.SHA256, GroundTruthSHA256: groundTruthDigest,
		SourceRevision: preflight.revision, SourceClean: preflight.clean, GOOS: runtime.GOOS, GOARCH: runtime.GOARCH, GoVersion: runtime.Version(), LogicalCPUs: runtime.NumCPU(),
		Population: spec.Population, Dimensions: spec.Dimensions, Metric: spec.Metric, SegmentEntries: matrix.segmentEntries, SegmentCount: len(index.readers), CandidateBudget: matrix.candidateBudget,
		BuildNanoseconds: buildElapsed.Nanoseconds(), WriteNanoseconds: writeElapsed.Nanoseconds(), OpenNanoseconds: openElapsed.Nanoseconds(), ArtifactBytes: index.artifact.Bytes, ArtifactSHA256: index.artifact.SHA256, VectorSectionBytes: index.VectorSectionBytes(), MaximumMappedSearchBytes: MaximumMappedVectorSearchBytes,
		MinimumRecallAt10: contract.MinimumRecallAt10, MaximumP95Nanoseconds: int64(50 * time.Millisecond), SegmentCoverage: segmentCoverage, Results: results,
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("ann_release_corrective_evidence=%s", raw)
	if strings.TrimSpace(os.Getenv(annReleaseCorrectiveRequireQualifiedEnv)) == "1" && !qualified {
		t.Fatal("no bounded progressive ANN strategy passed cold release gates")
	}
}

func evaluateReleaseCorrectiveStrategy(t *testing.T, ctx context.Context, index *parameterMatrixIndex, candidateBudget uint64, strategy releaseCorrectiveStrategy, spec annqual.DatasetSpec, dataset annqual.Dataset, truth annqual.GroundTruth, indexByID map[string]uint32, segmentByIndex []int, minimumRecall float64) releaseCorrectiveResult {
	t.Helper()
	type truthKey struct {
		query       int
		selectivity uint32
	}
	expected := make(map[truthKey]map[uint32]struct{}, len(truth.Records))
	truthIndexes := make(map[truthKey][]uint32, len(truth.Records))
	for _, record := range truth.Records {
		values := make(map[uint32]struct{}, minInt(10, len(record.Indexes)))
		for rank := 0; rank < len(record.Indexes) && rank < 10; rank++ {
			values[record.Indexes[rank]] = struct{}{}
		}
		key := truthKey{query: record.QueryIndex, selectivity: record.SelectivityBasisPoint}
		expected[key] = values
		truthIndexes[key] = record.Indexes
	}
	type recallAggregate struct {
		matches     int
		denominator int
	}
	recallBySelectivity := make(map[uint32]*recallAggregate, len(spec.FilterSelectivityBasisPoints))
	seed, err := annqual.ParseSeed(spec.Seed)
	if err != nil {
		t.Fatal(err)
	}
	eligibleIndexes := parameterMatrixEligibleIndexes(spec, seed)
	idByIndex := make([]string, len(dataset.Population))
	for id, indexValue := range indexByID {
		idByIndex[indexValue] = id
	}
	durations := make([]time.Duration, 0, len(dataset.Queries)*len(spec.FilterSelectivityBasisPoints))
	var examined uint64
	truncated := 0
	segmentAggregates := make([]releaseCorrectiveSegmentEvidence, len(index.readers))
	routingAggregates := make(map[uint32]*releaseProgressiveRoutingEvidence, len(spec.FilterSelectivityBasisPoints))
	for _, selectivity := range spec.FilterSelectivityBasisPoints {
		routingAggregates[selectivity] = &releaseProgressiveRoutingEvidence{SelectivityBasisPoints: selectivity}
	}
	for ordinal := range segmentAggregates {
		segmentAggregates[ordinal].Ordinal = ordinal
	}
	for queryIndex, query := range dataset.Queries {
		for _, selectivity := range spec.FilterSelectivityBasisPoints {
			started := time.Now()
			eligible := eligibleIndexes[selectivity]
			var searchResult correctiveSegmentSearchResult
			var reranked []Candidate
			usedANN := strategy.ExactFilteredThreshold == 0 || len(eligible) > strategy.ExactFilteredThreshold
			if !usedANN {
				reranked = exactParameterMatrixCandidates(query, spec.Metric, dataset.Population, eligible, idByIndex, 10)
				searchResult.Examined = uint64(len(eligible))
			} else {
				searchResult, err = searchCorrectiveParameterMatrixSegments(ctx, index.readers, candidateBudget, query, strategy, func(id string) bool {
					return annqual.Eligible(seed, int(indexByID[id]), selectivity)
				})
				if err != nil {
					t.Fatal(err)
				}
				reranked = rerankParameterMatrixCandidates(searchResult.Candidates, query, spec.Metric, dataset.Population, indexByID, 10)
			}
			durations = append(durations, time.Since(started))
			examined += searchResult.Examined
			if searchResult.Truncated {
				truncated++
			}
			if usedANN {
				key := truthKey{query: queryIndex, selectivity: selectivity}
				if err := addReleaseProgressiveRoutingEvidence(routingAggregates[selectivity], truthIndexes[key], segmentByIndex, deepenedCorrectiveSegments(searchResult), 10); err != nil {
					t.Fatal(err)
				}
			}
			for _, segment := range searchResult.segments {
				aggregate := &segmentAggregates[segment.ordinal]
				if segment.initial {
					aggregate.InitialSearches++
					aggregate.InitialExamined += segment.examined
					if segment.truncated {
						aggregate.InitialTruncated++
					}
				} else {
					aggregate.DeepSearches++
					aggregate.DeepExamined += segment.examined
					if segment.truncated {
						aggregate.DeepTruncated++
					}
				}
			}
			want := expected[truthKey{query: queryIndex, selectivity: selectivity}]
			aggregate := recallBySelectivity[selectivity]
			if aggregate == nil {
				aggregate = &recallAggregate{}
				recallBySelectivity[selectivity] = aggregate
			}
			aggregate.denominator += len(want)
			for _, candidate := range reranked {
				if _, ok := want[indexByID[candidate.ID]]; ok {
					aggregate.matches++
				}
			}
		}
	}
	recall := make([]tuningRecallEvidence, 0, len(spec.FilterSelectivityBasisPoints))
	qualified := truncated == 0
	for _, selectivity := range spec.FilterSelectivityBasisPoints {
		aggregate := recallBySelectivity[selectivity]
		value := tuningRecallEvidence{Effort: strategy.DeepEffort, SelectivityBasisPoints: selectivity, Matches: aggregate.matches, Denominator: aggregate.denominator, RecallAt10: float64(aggregate.matches) / float64(aggregate.denominator)}
		recall = append(recall, value)
		qualified = qualified && value.RecallAt10 >= minimumRecall
	}
	latency := tuningLatencyEvidence{Effort: strategy.DeepEffort, Samples: len(durations), P50Nanoseconds: percentile(durations, 0.50).Nanoseconds(), P95Nanoseconds: percentile(durations, 0.95).Nanoseconds(), P99Nanoseconds: percentile(durations, 0.99).Nanoseconds()}
	qualified = qualified && latency.P95Nanoseconds < int64(50*time.Millisecond)
	return releaseCorrectiveResult{
		Strategy: strategy, Recall: recall, Latency: latency,
		Candidates: tuningCandidateEvidence{Effort: strategy.DeepEffort, Examined: examined, TruncatedSearches: truncated},
		Segments:   segmentAggregates, Routing: finalizeReleaseProgressiveRoutingEvidence(routingAggregates, spec.FilterSelectivityBasisPoints), Qualified: qualified,
	}
}

func searchCorrectiveParameterMatrixSegments(ctx context.Context, readers []*Reader, candidateBudget uint64, query []float32, strategy releaseCorrectiveStrategy, eligible func(string) bool) (correctiveSegmentSearchResult, error) {
	if len(readers) == 0 {
		return correctiveSegmentSearchResult{SearchResult: SearchResult{Candidates: []Candidate{}}}, nil
	}
	ordinals := make([]int, len(readers))
	for ordinal := range ordinals {
		ordinals[ordinal] = ordinal
	}
	initial := searchCorrectiveSegmentPass(ctx, readers, ordinals, candidateBudget, query, strategy.InitialEffort, eligible)
	result := correctiveSegmentSearchResult{SearchResult: SearchResult{}}
	merged := make(map[string]Candidate)
	for _, outcome := range initial {
		if outcome.err != nil {
			return correctiveSegmentSearchResult{}, outcome.err
		}
		result.Examined += outcome.result.Examined
		result.Truncated = result.Truncated || outcome.result.Truncated
		result.segments = append(result.segments, correctiveSegmentSearchEvidence{ordinal: outcome.ordinal, initial: true, examined: outcome.result.Examined, truncated: outcome.result.Truncated})
		for _, candidate := range outcome.result.Candidates {
			merged[candidate.ID] = candidate
		}
	}
	if result.Truncated || result.Examined >= candidateBudget || strategy.MaximumDeepenedSegments <= 0 {
		result.Candidates = orderedCorrectiveCandidates(merged)
		return result, nil
	}
	type rankedSegment struct {
		ordinal      int
		hasCandidate bool
		bestScore    float64
	}
	ranked := make([]rankedSegment, len(initial))
	for index, outcome := range initial {
		ranked[index].ordinal = outcome.ordinal
		if len(outcome.result.Candidates) != 0 {
			ranked[index].hasCandidate = true
			ranked[index].bestScore = outcome.result.Candidates[0].Score
		}
	}
	sort.Slice(ranked, func(left, right int) bool {
		if ranked[left].hasCandidate != ranked[right].hasCandidate {
			return ranked[left].hasCandidate
		}
		if ranked[left].bestScore != ranked[right].bestScore {
			return ranked[left].bestScore > ranked[right].bestScore
		}
		return ranked[left].ordinal < ranked[right].ordinal
	})
	if len(ranked) > strategy.MaximumDeepenedSegments {
		ranked = ranked[:strategy.MaximumDeepenedSegments]
	}
	deepOrdinals := make([]int, len(ranked))
	for index := range ranked {
		deepOrdinals[index] = ranked[index].ordinal
	}
	deep := searchCorrectiveSegmentPass(ctx, readers, deepOrdinals, candidateBudget-result.Examined, query, strategy.DeepEffort, eligible)
	for _, outcome := range deep {
		if outcome.err != nil {
			return correctiveSegmentSearchResult{}, outcome.err
		}
		result.Examined += outcome.result.Examined
		result.Truncated = result.Truncated || outcome.result.Truncated
		result.segments = append(result.segments, correctiveSegmentSearchEvidence{ordinal: outcome.ordinal, examined: outcome.result.Examined, truncated: outcome.result.Truncated})
		for _, candidate := range outcome.result.Candidates {
			merged[candidate.ID] = candidate
		}
	}
	result.Candidates = orderedCorrectiveCandidates(merged)
	return result, nil
}

func searchCorrectiveSegmentPass(ctx context.Context, readers []*Reader, ordinals []int, candidateBudget uint64, query []float32, effort int, eligible func(string) bool) []correctiveSegmentPassOutcome {
	outcomes := make([]correctiveSegmentPassOutcome, len(ordinals))
	if len(ordinals) == 0 {
		return outcomes
	}
	budgets := make([]uint64, len(ordinals))
	base, remainder := candidateBudget/uint64(len(ordinals)), candidateBudget%uint64(len(ordinals))
	for index := range budgets {
		budgets[index] = base
		if uint64(index) < remainder {
			budgets[index]++
		}
	}
	workers := minInt(len(ordinals), maximumConcurrentMatrixSegmentSearches)
	work := make(chan int)
	var wait sync.WaitGroup
	wait.Add(workers)
	for worker := 0; worker < workers; worker++ {
		go func() {
			defer wait.Done()
			for index := range work {
				ordinal := ordinals[index]
				outcomes[index].ordinal = ordinal
				if budgets[index] == 0 {
					outcomes[index].result.Truncated = true
					continue
				}
				limit := 10
				if budgets[index] < uint64(limit) {
					limit = int(budgets[index])
				}
				result, err := readers[ordinal].SearchContext(ctx, query, SearchOptions{Limit: limit, Effort: effort, MaximumCandidates: budgets[index], Eligible: eligible})
				outcomes[index].result = result
				outcomes[index].err = err
			}
		}()
	}
	for index := range ordinals {
		work <- index
	}
	close(work)
	wait.Wait()
	return outcomes
}

func orderedCorrectiveCandidates(values map[string]Candidate) []Candidate {
	out := make([]Candidate, 0, len(values))
	for _, candidate := range values {
		out = append(out, candidate)
	}
	sort.Slice(out, func(left, right int) bool { return out[left].ID < out[right].ID })
	return out
}
