package service

import (
	"testing"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestBenchmarkCandidateAdaptiveGenerationPolicyUsesRecordedSmallScaleThresholds(t *testing.T) {
	policy := BenchmarkCandidateAdaptiveGenerationPolicy()
	if policy.PromotionEntryCount != 25_000 || policy.DemotionEntryCount != 10_000 {
		t.Fatalf("benchmark candidate adaptive policy = %+v", policy)
	}
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestAdaptiveGenerationPolicyUsesHysteresis(t *testing.T) {
	policy := AdaptiveGenerationPolicy{PromotionEntryCount: 10_000, DemotionEntryCount: 6_000}
	permitted := []indexmodel.Algorithm{indexmodel.AlgorithmFlat, indexmodel.AlgorithmHNSW}
	cases := []struct {
		name    string
		current indexmodel.Algorithm
		count   uint64
		want    indexmodel.Algorithm
	}{
		{name: "small starts Flat", count: 9_999, want: indexmodel.AlgorithmFlat},
		{name: "promotes at threshold", current: indexmodel.AlgorithmFlat, count: 10_000, want: indexmodel.AlgorithmHNSW},
		{name: "retains HNSW inside band", current: indexmodel.AlgorithmHNSW, count: 6_001, want: indexmodel.AlgorithmHNSW},
		{name: "demotes at threshold", current: indexmodel.AlgorithmHNSW, count: 6_000, want: indexmodel.AlgorithmFlat},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			got, err := policy.Select(test.current, test.count, permitted)
			if err != nil {
				t.Fatal(err)
			}
			if got != test.want {
				t.Fatalf("Select() = %s, want %s", got, test.want)
			}
		})
	}
}

func TestHNSWBuildMemoryEstimateFailsClosed(t *testing.T) {
	if exceedsHNSWBuildMemory(1_000, 128, 16, maximumHNSWBuildWorkingMemoryBytes) {
		t.Fatal("small HNSW build exceeded the memory estimate")
	}
	if !exceedsHNSWBuildMemory(1_000_000, 768, 16, maximumHNSWBuildWorkingMemoryBytes) {
		t.Fatal("large HNSW build bypassed the memory estimate")
	}
	if exceedsHNSWBuildMemory(uint64(DefaultHNSWSegmentEntries), 768, 16, maximumHNSWBuildWorkingMemoryBytes) {
		t.Fatal("default 25k segment exceeded the maintenance memory estimate")
	}
}

func TestAdaptiveGenerationPolicyHonorsImmutablePermissions(t *testing.T) {
	policy := AdaptiveGenerationPolicy{PromotionEntryCount: 100, DemotionEntryCount: 50}
	for _, test := range []struct {
		permitted []indexmodel.Algorithm
		want      indexmodel.Algorithm
	}{
		{permitted: []indexmodel.Algorithm{indexmodel.AlgorithmFlat}, want: indexmodel.AlgorithmFlat},
		{permitted: []indexmodel.Algorithm{indexmodel.AlgorithmHNSW}, want: indexmodel.AlgorithmHNSW},
	} {
		got, err := policy.Select("", 1_000_000, test.permitted)
		if err != nil {
			t.Fatal(err)
		}
		if got != test.want {
			t.Fatalf("Select(%v) = %s, want %s", test.permitted, got, test.want)
		}
	}
	if _, err := (AdaptiveGenerationPolicy{PromotionEntryCount: 100, DemotionEntryCount: 100}).Select("", 1, []indexmodel.Algorithm{indexmodel.AlgorithmFlat}); err == nil {
		t.Fatal("Select() accepted a policy without hysteresis")
	}
}
