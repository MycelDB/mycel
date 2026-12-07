package hnsw

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"testing"
	"time"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestControlledANNBenchmarkGate(t *testing.T) {
	if os.Getenv("MYCEL_ANN_CONTROLLED_BENCHMARK") != "1" {
		t.Skip("set MYCEL_ANN_CONTROLLED_BENCHMARK=1 in the controlled runner")
	}
	const (
		dimensions = 64
		samples    = 200
	)
	for _, population := range []int{1_000, 25_000} {
		entries := testEntries(population, dimensions, uint64(population))
		query := testVector(dimensions, 0x9e3779b97f4a7c15^uint64(population))
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		buildStarted := time.Now()
		graph, err := Build(entries, DefaultConfiguration(dimensions, indexmodel.MetricInnerProduct))
		if err != nil {
			t.Fatal(err)
		}
		buildElapsed := time.Since(buildStarted)
		runtime.ReadMemStats(&after)
		buildAllocated := after.TotalAlloc - before.TotalAlloc
		path := filepath.Join(t.TempDir(), "generation.mycelhnsw")
		header := validFormatHeader()
		if _, err := WriteFile(context.Background(), path, header, graph); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		options := SearchOptions{Limit: 10, Effort: 200, MaximumCandidates: 50_000}
		for warmup := 0; warmup < 50; warmup++ {
			if _, err := graph.Search(query, options); err != nil {
				t.Fatal(err)
			}
		}
		annDurations := make([]time.Duration, samples)
		exactDurations := make([]time.Duration, samples)
		var scoreSink float64
		for sample := 0; sample < samples; sample++ {
			started := time.Now()
			if _, err := graph.Search(query, options); err != nil {
				t.Fatal(err)
			}
			annDurations[sample] = time.Since(started)
			started = time.Now()
			best := -1e300
			for _, entry := range entries {
				score := vectorScore(indexmodel.MetricInnerProduct, query, entry.Vector)
				if score > best {
					best = score
				}
			}
			exactDurations[sample] = time.Since(started)
			scoreSink += best
		}
		if scoreSink == 0 {
			t.Fatal("exact benchmark score sink was not consumed")
		}
		annP50, annP95 := percentile(annDurations, 0.50), percentile(annDurations, 0.95)
		exactP50, exactP95 := percentile(exactDurations, 0.50), percentile(exactDurations, 0.95)
		t.Logf("population=%d dimensions=%d build=%s build_allocated_bytes=%d artifact_bytes=%d ann_p50=%s ann_p95=%s exact_scan_p50=%s exact_scan_p95=%s", population, dimensions, buildElapsed, buildAllocated, info.Size(), annP50, annP95, exactP50, exactP95)
		if population == 25_000 {
			if annP95 >= 50*time.Millisecond {
				t.Fatalf("warm ANN p95 %s exceeds 50ms gate", annP95)
			}
			if annP95 >= exactP95 {
				t.Fatalf("warm ANN p95 %s does not improve exact scan p95 %s at promotion scope", annP95, exactP95)
			}
		}
	}
}

func TestControlledANNSegmentBuildMemoryGate(t *testing.T) {
	if os.Getenv("MYCEL_ANN_SEGMENT_BUILD_BENCHMARK") != "1" {
		t.Skip("set MYCEL_ANN_SEGMENT_BUILD_BENCHMARK=1 in the controlled segment-build runner")
	}
	const (
		population = 25_000
		dimensions = 768
		memoryGate = uint64(512 << 20)
	)
	runtime.GC()
	stopMemory := startMemorySampler()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	entries := testEntries(population, dimensions, 0x6a09e667f3bcc909)
	started := time.Now()
	graph, err := BuildOwnedContext(context.Background(), entries, DefaultConfiguration(dimensions, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	runtime.ReadMemStats(&after)
	peaks := stopMemory()
	if graph.Count() != population {
		t.Fatalf("segment graph count = %d, want %d", graph.Count(), population)
	}
	t.Logf("population=%d dimensions=%d build=%s build_allocated_bytes=%d peak_heap_bytes=%d peak_system_bytes=%d", population, dimensions, elapsed, after.TotalAlloc-before.TotalAlloc, peaks.heap, peaks.sys)
	if peaks.heap > memoryGate {
		t.Fatalf("segment peak heap %d exceeds %d-byte maintenance gate", peaks.heap, memoryGate)
	}
}

func TestControlledANNMillionVectorBenchmarkGate(t *testing.T) {
	if os.Getenv("MYCEL_ANN_MILLION_VECTOR_BENCHMARK") != "1" {
		t.Skip("set MYCEL_ANN_MILLION_VECTOR_BENCHMARK=1 in the controlled large-dataset runner")
	}
	const (
		dimensions    = 768
		annSamples    = 100
		exactSamples  = 5
		recallQueries = 5
	)
	population := 1_000_000
	if raw := os.Getenv("MYCEL_ANN_LARGE_POPULATION"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value <= 0 || value > 1_000_000 {
			t.Fatalf("MYCEL_ANN_LARGE_POPULATION must be between 1 and 1000000")
		}
		population = value
	}
	generationStarted := time.Now()
	entries := testEntries(population, dimensions, 0x6a09e667f3bcc909)
	generationElapsed := time.Since(generationStarted)
	query := testVector(dimensions, 0xbb67ae8584caa73b)

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	buildStarted := time.Now()
	graph, err := Build(entries, DefaultConfiguration(dimensions, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	buildElapsed := time.Since(buildStarted)
	runtime.ReadMemStats(&after)

	path := filepath.Join(t.TempDir(), "million-vector-generation.mycelhnsw")
	writeStarted := time.Now()
	if _, err := WriteFile(context.Background(), path, validFormatHeader(), graph); err != nil {
		t.Fatal(err)
	}
	writeElapsed := time.Since(writeStarted)
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}

	options := SearchOptions{Limit: 10, Effort: 200, MaximumCandidates: 50_000}
	for warmup := 0; warmup < 100; warmup++ {
		if _, err := graph.Search(query, options); err != nil {
			t.Fatal(err)
		}
	}
	annDurations := make([]time.Duration, annSamples)
	for sample := range annDurations {
		started := time.Now()
		if _, err := graph.Search(query, options); err != nil {
			t.Fatal(err)
		}
		annDurations[sample] = time.Since(started)
	}
	exactDurations := make([]time.Duration, exactSamples)
	for sample := range exactDurations {
		started := time.Now()
		_ = exactTopKBounded(entries, query, 10)
		exactDurations[sample] = time.Since(started)
	}

	recallEfforts := []int{200, 400, 800, 1_600, 3_200, 4_096}
	matchedByEffort := make(map[int]int, len(recallEfforts))
	for queryIndex := 0; queryIndex < recallQueries; queryIndex++ {
		recallQuery := testVector(dimensions, 0x3c6ef372fe94f82b^uint64(queryIndex))
		exact := exactTopKBounded(entries, recallQuery, 10)
		expected := make(map[string]struct{}, len(exact))
		for _, id := range exact {
			expected[id] = struct{}{}
		}
		for _, effort := range recallEfforts {
			result, err := graph.Search(recallQuery, SearchOptions{Limit: 10, Effort: effort, MaximumCandidates: 500_000})
			if err != nil {
				t.Fatal(err)
			}
			for _, candidate := range result.Candidates {
				if _, ok := expected[candidate.ID]; ok {
					matchedByEffort[effort]++
				}
			}
		}
	}
	recall := float64(matchedByEffort[200]) / float64(recallQueries*10)
	annP50, annP95 := percentile(annDurations, 0.50), percentile(annDurations, 0.95)
	exactP50, exactP95 := percentile(exactDurations, 0.50), percentile(exactDurations, 0.95)
	t.Logf("population=%d dimensions=%d generation=%s build=%s write=%s build_total_allocated_bytes=%d build_heap_delta_bytes=%d build_sys_delta_bytes=%d artifact_bytes=%d ann_p50=%s ann_p95=%s exact_scan_p50=%s exact_scan_p95=%s recall_matches_by_effort=%v recall_denominator=%d", population, dimensions, generationElapsed, buildElapsed, writeElapsed, after.TotalAlloc-before.TotalAlloc, positiveDelta(after.HeapAlloc, before.HeapAlloc), positiveDelta(after.Sys, before.Sys), info.Size(), annP50, annP95, exactP50, exactP95, matchedByEffort, recallQueries*10)
	if recall < 0.95 {
		t.Fatalf("recall@10 %.4f at effort 200 is below 0.95", recall)
	}
	if annP95 >= 50*time.Millisecond {
		t.Fatalf("warm ANN p95 %s exceeds 50ms gate", annP95)
	}
	if annP95 >= exactP95 {
		t.Fatalf("warm ANN p95 %s does not improve exact scan p95 %s", annP95, exactP95)
	}
}

func TestExactTopKBoundedMatchesReference(t *testing.T) {
	entries := testEntries(2_048, 64, 91)
	for queryIndex := 0; queryIndex < 8; queryIndex++ {
		query := testVector(64, uint64(queryIndex+1))
		got := exactTopKBounded(entries, query, 10)
		want := exactTopK(entries, query, 10)
		if len(got) != len(want) {
			t.Fatalf("query %d result length = %d; want %d", queryIndex, len(got), len(want))
		}
		for index := range want {
			if got[index] != want[index] {
				t.Fatalf("query %d result %d = %s; want %s", queryIndex, index, got[index], want[index])
			}
		}
	}
}

func exactTopKBounded(entries []Entry, query []float32, limit int) []string {
	type scored struct {
		id    string
		score float64
	}
	best := make([]scored, 0, limit)
	for _, entry := range entries {
		candidate := scored{id: entry.ID, score: vectorScore(indexmodel.MetricInnerProduct, query, entry.Vector)}
		position := sort.Search(len(best), func(index int) bool {
			return candidate.score > best[index].score || candidate.score == best[index].score && candidate.id < best[index].id
		})
		if position >= limit {
			continue
		}
		if len(best) < limit {
			best = append(best, scored{})
		}
		copy(best[position+1:], best[position:len(best)-1])
		best[position] = candidate
	}
	out := make([]string, len(best))
	for index := range best {
		out[index] = best[index].id
	}
	return out
}

func positiveDelta(after, before uint64) uint64 {
	if after <= before {
		return 0
	}
	return after - before
}

func percentile(values []time.Duration, quantile float64) time.Duration {
	ordered := append([]time.Duration(nil), values...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	index := int(float64(len(ordered)-1) * quantile)
	return ordered[index]
}
