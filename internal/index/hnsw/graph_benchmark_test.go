package hnsw

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func BenchmarkHNSWFileBackedSearchAccess(b *testing.B) {
	const (
		population = 2_000
		dimensions = 768
	)
	graph, err := Build(testEntries(population, dimensions, 0x243f6a8885a308d3), DefaultConfiguration(dimensions, indexmodel.MetricInnerProduct))
	if err != nil {
		b.Fatal(err)
	}
	path := filepath.Join(b.TempDir(), "generation.mycelhnsw")
	if _, err := WriteFile(context.Background(), path, validFormatHeader(), graph); err != nil {
		b.Fatal(err)
	}
	query := testVector(dimensions, 0x9e3779b97f4a7c15)
	options := SearchOptions{Limit: 10, Effort: 200, MaximumCandidates: 50_000}
	for _, mapped := range []bool{true, false} {
		name := "pread"
		if mapped {
			name = "mmap"
		}
		b.Run(name, func(b *testing.B) {
			reader, _, err := Open(context.Background(), path)
			if err != nil {
				b.Fatal(err)
			}
			defer reader.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				var result SearchResult
				var searchErr error
				if mapped {
					result, searchErr = reader.Search(query, options)
				} else {
					reader.mu.RLock()
					result, searchErr = search(context.Background(), &fileSearchSource{reader: reader, raw: make([]byte, reader.vectorBytes)}, query, options)
					reader.mu.RUnlock()
				}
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
