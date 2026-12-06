package hnsw

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"sort"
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

func percentile(values []time.Duration, quantile float64) time.Duration {
	ordered := append([]time.Duration(nil), values...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	index := int(float64(len(ordered)-1) * quantile)
	return ordered[index]
}
