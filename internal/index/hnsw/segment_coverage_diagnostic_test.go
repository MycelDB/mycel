package hnsw

import (
	"errors"
	"math"
	"sort"
	"testing"

	"github.com/myceldb/mycel/internal/search/reference/annqual"
)

type releaseSegmentCountHistogram struct {
	DistinctSegments int `json:"distinct_segments"`
	Queries          int `json:"queries"`
}

type releaseSegmentCoverageEvidence struct {
	SelectivityBasisPoints      uint32                         `json:"selectivity_basis_points"`
	Queries                     int                            `json:"queries"`
	ExactTop10Items             int                            `json:"exact_top_10_items"`
	DistinctSegmentOccurrences  int                            `json:"distinct_segment_occurrences"`
	MinimumDistinctSegments     int                            `json:"minimum_distinct_segments"`
	P50DistinctSegments         int                            `json:"p50_distinct_segments"`
	P95DistinctSegments         int                            `json:"p95_distinct_segments"`
	MaximumDistinctSegments     int                            `json:"maximum_distinct_segments"`
	DistinctSegmentDistribution []releaseSegmentCountHistogram `json:"distinct_segment_distribution"`
}

type releaseProgressiveRoutingEvidence struct {
	SelectivityBasisPoints          uint32  `json:"selectivity_basis_points"`
	ANNQueries                      int     `json:"ann_queries"`
	DeepenedSegmentOccurrences      int     `json:"deepened_segment_occurrences"`
	ExactTop10Items                 int     `json:"exact_top_10_items"`
	DeepenedExactTop10Items         int     `json:"deepened_exact_top_10_items"`
	ExactTop10ItemCoverage          float64 `json:"exact_top_10_item_coverage"`
	ExactSegmentOccurrences         int     `json:"exact_segment_occurrences"`
	DeepenedExactSegmentOccurrences int     `json:"deepened_exact_segment_occurrences"`
	ExactSegmentCoverage            float64 `json:"exact_segment_coverage"`
}

func parameterMatrixSegmentByPopulationIndex(entries []Entry, indexByID map[string]uint32, segmentEntries int) ([]int, error) {
	if len(entries) == 0 || segmentEntries <= 0 || len(indexByID) != len(entries) {
		return nil, errors.New("ANN segment coverage mapping is invalid")
	}
	out := make([]int, len(entries))
	seen := make([]bool, len(entries))
	for sortedIndex, entry := range entries {
		populationIndex, ok := indexByID[entry.ID]
		if !ok || int(populationIndex) >= len(out) || seen[populationIndex] {
			return nil, errors.New("ANN segment coverage identity mapping is incomplete or duplicated")
		}
		seen[populationIndex] = true
		out[populationIndex] = sortedIndex / segmentEntries
	}
	for _, ok := range seen {
		if !ok {
			return nil, errors.New("ANN segment coverage population mapping is incomplete")
		}
	}
	return out, nil
}

func summarizeReleaseSegmentCoverage(truth annqual.GroundTruth, segmentByIndex []int, topK int) ([]releaseSegmentCoverageEvidence, error) {
	if len(segmentByIndex) == 0 || topK <= 0 {
		return nil, errors.New("ANN segment coverage inputs are invalid")
	}
	type coverageAggregate struct {
		queries        int
		items          int
		distinctCounts []int
		distinctTotal  int
		histogram      map[int]int
	}
	aggregates := make(map[uint32]*coverageAggregate)
	order := make([]uint32, 0)
	for _, record := range truth.Records {
		aggregate := aggregates[record.SelectivityBasisPoint]
		if aggregate == nil {
			aggregate = &coverageAggregate{histogram: make(map[int]int)}
			aggregates[record.SelectivityBasisPoint] = aggregate
			order = append(order, record.SelectivityBasisPoint)
		}
		segments := make(map[int]struct{})
		limit := minInt(topK, len(record.Indexes))
		for rank := 0; rank < limit; rank++ {
			index := record.Indexes[rank]
			if int(index) >= len(segmentByIndex) {
				return nil, errors.New("ANN segment coverage ground truth index is out of range")
			}
			segments[segmentByIndex[index]] = struct{}{}
		}
		count := len(segments)
		aggregate.queries++
		aggregate.items += limit
		aggregate.distinctCounts = append(aggregate.distinctCounts, count)
		aggregate.distinctTotal += count
		aggregate.histogram[count]++
	}
	out := make([]releaseSegmentCoverageEvidence, 0, len(order))
	for _, selectivity := range order {
		aggregate := aggregates[selectivity]
		sort.Ints(aggregate.distinctCounts)
		histogramKeys := make([]int, 0, len(aggregate.histogram))
		for count := range aggregate.histogram {
			histogramKeys = append(histogramKeys, count)
		}
		sort.Ints(histogramKeys)
		histogram := make([]releaseSegmentCountHistogram, 0, len(histogramKeys))
		for _, count := range histogramKeys {
			histogram = append(histogram, releaseSegmentCountHistogram{DistinctSegments: count, Queries: aggregate.histogram[count]})
		}
		out = append(out, releaseSegmentCoverageEvidence{
			SelectivityBasisPoints: selectivity, Queries: aggregate.queries, ExactTop10Items: aggregate.items,
			DistinctSegmentOccurrences: aggregate.distinctTotal,
			MinimumDistinctSegments:    aggregate.distinctCounts[0], P50DistinctSegments: discretePercentile(aggregate.distinctCounts, 0.50),
			P95DistinctSegments: discretePercentile(aggregate.distinctCounts, 0.95), MaximumDistinctSegments: aggregate.distinctCounts[len(aggregate.distinctCounts)-1],
			DistinctSegmentDistribution: histogram,
		})
	}
	return out, nil
}

func addReleaseProgressiveRoutingEvidence(evidence *releaseProgressiveRoutingEvidence, indexes []uint32, segmentByIndex []int, deepened map[int]struct{}, topK int) error {
	if evidence == nil || len(segmentByIndex) == 0 || topK <= 0 {
		return errors.New("ANN progressive routing evidence inputs are invalid")
	}
	segments := make(map[int]struct{})
	limit := minInt(topK, len(indexes))
	evidence.ANNQueries++
	evidence.DeepenedSegmentOccurrences += len(deepened)
	evidence.ExactTop10Items += limit
	for rank := 0; rank < limit; rank++ {
		index := indexes[rank]
		if int(index) >= len(segmentByIndex) {
			return errors.New("ANN progressive routing ground truth index is out of range")
		}
		segment := segmentByIndex[index]
		segments[segment] = struct{}{}
		if _, ok := deepened[segment]; ok {
			evidence.DeepenedExactTop10Items++
		}
	}
	evidence.ExactSegmentOccurrences += len(segments)
	for segment := range segments {
		if _, ok := deepened[segment]; ok {
			evidence.DeepenedExactSegmentOccurrences++
		}
	}
	return nil
}

func finalizeReleaseProgressiveRoutingEvidence(values map[uint32]*releaseProgressiveRoutingEvidence, selectivities []uint32) []releaseProgressiveRoutingEvidence {
	out := make([]releaseProgressiveRoutingEvidence, 0, len(selectivities))
	for _, selectivity := range selectivities {
		value := releaseProgressiveRoutingEvidence{SelectivityBasisPoints: selectivity}
		if existing := values[selectivity]; existing != nil {
			value = *existing
		}
		if value.ExactTop10Items != 0 {
			value.ExactTop10ItemCoverage = float64(value.DeepenedExactTop10Items) / float64(value.ExactTop10Items)
		}
		if value.ExactSegmentOccurrences != 0 {
			value.ExactSegmentCoverage = float64(value.DeepenedExactSegmentOccurrences) / float64(value.ExactSegmentOccurrences)
		}
		out = append(out, value)
	}
	return out
}

func deepenedCorrectiveSegments(result correctiveSegmentSearchResult) map[int]struct{} {
	out := make(map[int]struct{})
	for _, segment := range result.segments {
		if !segment.initial {
			out[segment.ordinal] = struct{}{}
		}
	}
	return out
}

func discretePercentile(sortedValues []int, percentile float64) int {
	if len(sortedValues) == 0 {
		return 0
	}
	index := int(math.Ceil(percentile*float64(len(sortedValues)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sortedValues) {
		index = len(sortedValues) - 1
	}
	return sortedValues[index]
}

func TestReleaseSegmentCoverageOracleTracksIdentityRanges(t *testing.T) {
	truth := annqual.GroundTruth{Records: []annqual.GroundTruthRecord{
		{QueryIndex: 0, SelectivityBasisPoint: 10_000, Indexes: []uint32{0, 1, 2, 3}},
		{QueryIndex: 1, SelectivityBasisPoint: 10_000, Indexes: []uint32{4, 5, 6, 7}},
	}}
	segmentByIndex := []int{0, 0, 1, 2, 2, 2, 3, 3}
	evidence, err := summarizeReleaseSegmentCoverage(truth, segmentByIndex, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(evidence) != 1 {
		t.Fatalf("segment coverage evidence = %+v", evidence)
	}
	value := evidence[0]
	if value.Queries != 2 || value.ExactTop10Items != 8 || value.DistinctSegmentOccurrences != 5 || value.MinimumDistinctSegments != 2 || value.P50DistinctSegments != 2 || value.P95DistinctSegments != 3 || value.MaximumDistinctSegments != 3 {
		t.Fatalf("segment coverage evidence = %+v", value)
	}
	if len(value.DistinctSegmentDistribution) != 2 || value.DistinctSegmentDistribution[0] != (releaseSegmentCountHistogram{DistinctSegments: 2, Queries: 1}) || value.DistinctSegmentDistribution[1] != (releaseSegmentCountHistogram{DistinctSegments: 3, Queries: 1}) {
		t.Fatalf("segment coverage histogram = %+v", value.DistinctSegmentDistribution)
	}
}

func TestReleaseProgressiveRoutingOracleTracksDeepenedExactRanges(t *testing.T) {
	values := map[uint32]*releaseProgressiveRoutingEvidence{
		10_000: {SelectivityBasisPoints: 10_000},
	}
	if err := addReleaseProgressiveRoutingEvidence(values[10_000], []uint32{0, 1, 2, 3}, []int{0, 0, 1, 2}, map[int]struct{}{0: {}, 2: {}}, 4); err != nil {
		t.Fatal(err)
	}
	out := finalizeReleaseProgressiveRoutingEvidence(values, []uint32{10_000, 10})
	if len(out) != 2 {
		t.Fatalf("routing evidence = %+v", out)
	}
	value := out[0]
	if value.ANNQueries != 1 || value.DeepenedSegmentOccurrences != 2 || value.ExactTop10Items != 4 || value.DeepenedExactTop10Items != 3 || value.ExactTop10ItemCoverage != 0.75 || value.ExactSegmentOccurrences != 3 || value.DeepenedExactSegmentOccurrences != 2 || value.ExactSegmentCoverage != 2.0/3.0 {
		t.Fatalf("routing evidence = %+v", value)
	}
	if out[1] != (releaseProgressiveRoutingEvidence{SelectivityBasisPoints: 10}) {
		t.Fatalf("exact-fallback routing evidence = %+v", out[1])
	}
}

func TestParameterMatrixSegmentCoverageMappingUsesSortedIdentityRanges(t *testing.T) {
	entries := []Entry{{ID: "c"}, {ID: "a"}, {ID: "d"}, {ID: "b"}}
	indexByID := map[string]uint32{"a": 0, "b": 1, "c": 2, "d": 3}
	segments, err := parameterMatrixSegmentByPopulationIndex(entries, indexByID, 2)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int{0, 1, 0, 1}; !equalIntSlice(segments, want) {
		t.Fatalf("segment mapping = %v, want %v", segments, want)
	}
	if _, err := parameterMatrixSegmentByPopulationIndex(entries, map[string]uint32{"a": 0}, 2); err == nil {
		t.Fatal("segment mapping accepted incomplete identities")
	}
}

func equalIntSlice(left, right []int) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
