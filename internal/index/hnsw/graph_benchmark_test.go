package hnsw

import (
	"fmt"
	"testing"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func BenchmarkHNSWSearch(b *testing.B) {
	for _, population := range []int{1_000, 10_000} {
		b.Run(fmt.Sprintf("population_%d", population), func(b *testing.B) {
			const dimensions = 64
			graph, err := Build(testEntries(population, dimensions, uint64(population)), DefaultConfiguration(dimensions, indexmodel.MetricInnerProduct))
			if err != nil {
				b.Fatal(err)
			}
			query := testVector(dimensions, 0x9e3779b97f4a7c15)
			options := SearchOptions{Limit: 10, Effort: 200, MaximumCandidates: 50_000}
			b.ReportMetric(float64(population), "vectors")
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				result, searchErr := graph.Search(query, options)
				if searchErr != nil {
					b.Fatal(searchErr)
				}
				if len(result.Candidates) != 10 {
					b.Fatalf("candidate count = %d", len(result.Candidates))
				}
			}
		})
	}
}
