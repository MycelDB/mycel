package hnsw

import (
	"fmt"
	"math"
	"sort"
	"testing"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestConfigurationDefaultsAndBounds(t *testing.T) {
	configuration := (Configuration{Dimensions: 8, Metric: indexmodel.MetricInnerProduct}).Normalized()
	if configuration.MaximumConnections != DefaultMaximumConnections || configuration.ConstructionEffort != DefaultConstructionEffort {
		t.Fatalf("defaults = %+v", configuration)
	}
	if err := configuration.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	for _, invalid := range []Configuration{
		{Dimensions: 0, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 16, ConstructionEffort: 200},
		{Dimensions: 8, Metric: "INVALID", MaximumConnections: 16, ConstructionEffort: 200},
		{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 3, ConstructionEffort: 200},
		{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 16, ConstructionEffort: 15},
	} {
		if err := invalid.Validate(); err == nil {
			t.Fatalf("Validate() accepted %+v", invalid)
		}
	}
}

func TestDeterministicLevelUsesMaximumConnectionDistribution(t *testing.T) {
	configuration := DefaultConfiguration(8, indexmodel.MetricInnerProduct)
	var levelOne, levelTwo int
	for index := 0; index < 10_000; index++ {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("ann-level-%08d", index)))
		level := deterministicLevel(id, configuration)
		if level >= 1 {
			levelOne++
		}
		if level >= 2 {
			levelTwo++
		}
	}
	if levelOne < 500 || levelOne > 750 {
		t.Fatalf("level >= 1 population = %d; want approximately 10000/16", levelOne)
	}
	if levelTwo < 20 || levelTwo > 70 {
		t.Fatalf("level >= 2 population = %d; want approximately 10000/256", levelTwo)
	}
}

func TestBuildIsDeterministicAndRejectsDuplicateEntries(t *testing.T) {
	entries := testEntries(128, 8, 17)
	configuration := DefaultConfiguration(8, indexmodel.MetricInnerProduct)
	left, err := Build(entries, configuration)
	if err != nil {
		t.Fatal(err)
	}
	reversed := append([]Entry(nil), entries...)
	for leftIndex, rightIndex := 0, len(reversed)-1; leftIndex < rightIndex; leftIndex, rightIndex = leftIndex+1, rightIndex-1 {
		reversed[leftIndex], reversed[rightIndex] = reversed[rightIndex], reversed[leftIndex]
	}
	right, err := Build(reversed, configuration)
	if err != nil {
		t.Fatal(err)
	}
	if graphSignature(left) != graphSignature(right) {
		t.Fatal("graph differs when input order changes")
	}
	_, err = Build(append(entries, entries[0]), configuration)
	if err == nil {
		t.Fatal("Build() accepted a duplicate identity")
	}
}

func TestSearchSupportsMetricsEligibilityAndSecurityExclusion(t *testing.T) {
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()}
	vectors := [][]float32{{1, 0}, {0.9, 0.1}, {0, 1}, {-1, 0}}
	for _, metric := range []indexmodel.Metric{indexmodel.MetricInnerProduct, indexmodel.MetricCosine, indexmodel.MetricSquaredL2} {
		entries := make([]Entry, len(ids))
		for index := range ids {
			entries[index] = Entry{ID: ids[index], Vector: vectors[index]}
		}
		graph, err := Build(entries, DefaultConfiguration(2, metric))
		if err != nil {
			t.Fatalf("Build(%s) error = %v", metric, err)
		}
		result, err := graph.Search([]float32{1, 0}, SearchOptions{Limit: 2, Effort: 4, MaximumCandidates: 64})
		if err != nil {
			t.Fatalf("Search(%s) error = %v", metric, err)
		}
		if len(result.Candidates) != 2 || result.Candidates[0].ID != ids[0] || result.Candidates[1].ID != ids[1] {
			t.Fatalf("Search(%s) candidates = %+v", metric, result.Candidates)
		}
		result, err = graph.Search([]float32{1, 0}, SearchOptions{
			Limit: 2, Effort: 4, MaximumCandidates: 64,
			Authorize: func(id string) bool { return id != ids[0] },
			Eligible:  func(id string) bool { return id != ids[2] },
		})
		if err != nil {
			t.Fatalf("filtered Search(%s) error = %v", metric, err)
		}
		for _, candidate := range result.Candidates {
			if candidate.ID == ids[0] || candidate.ID == ids[2] {
				t.Fatalf("filtered Search(%s) returned excluded candidate %+v", metric, candidate)
			}
		}
	}
}

func TestSearchCandidateBudgetIsHard(t *testing.T) {
	graph, err := Build(testEntries(256, 16, 29), DefaultConfiguration(16, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	result, err := graph.Search(testVector(16, 91), SearchOptions{Limit: 10, Effort: 100, MaximumCandidates: 5})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Truncated || result.Examined != 5 {
		t.Fatalf("budget result = %+v", result)
	}
}

func TestFixedSeedRecallAt10(t *testing.T) {
	const (
		populationCount = 1024
		queryCount      = 24
		dimensions      = 32
	)
	entries := testEntries(populationCount, dimensions, 6840227782638526189)
	graph, err := Build(entries, DefaultConfiguration(dimensions, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	generator := testGenerator{state: 0x9e3779b97f4a7c15}
	totalMatches := 0
	for queryIndex := 0; queryIndex < queryCount; queryIndex++ {
		query := make([]float32, dimensions)
		for dimension := range query {
			query[dimension] = float32(int64(generator.next()%2001)-1000) / 1000
		}
		expected := exactTopK(entries, query, 10)
		result, err := graph.Search(query, SearchOptions{Limit: 10, Effort: 200, MaximumCandidates: 20_000})
		if err != nil {
			t.Fatalf("query %d: %v", queryIndex, err)
		}
		got := make(map[string]struct{}, len(result.Candidates))
		for _, candidate := range result.Candidates {
			got[candidate.ID] = struct{}{}
		}
		for _, id := range expected {
			if _, ok := got[id]; ok {
				totalMatches++
			}
		}
	}
	recall := float64(totalMatches) / float64(queryCount*10)
	if recall < 0.95 {
		t.Fatalf("recall@10 = %.4f, want at least 0.95", recall)
	}
}

func graphSignature(graph *Graph) string {
	value := fmt.Sprintf("%d/%d/%d", graph.entryPoint, graph.maximumLevel, len(graph.nodes))
	for _, node := range graph.nodes {
		value += fmt.Sprintf("|%s/%d", node.id, node.level)
		for _, neighbors := range node.neighbors {
			value += fmt.Sprintf("/%v", neighbors)
		}
	}
	return value
}

func testEntries(count, dimensions int, seed uint64) []Entry {
	generator := testGenerator{state: seed}
	entries := make([]Entry, count)
	for index := range entries {
		vector := make([]float32, dimensions)
		for dimension := range vector {
			vector[dimension] = float32(int64(generator.next()%2001)-1000) / 1000
		}
		entries[index] = Entry{ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("ann-entry-%08d", index))).String(), Vector: vector}
	}
	return entries
}

func testVector(dimensions int, seed uint64) []float32 {
	generator := testGenerator{state: seed}
	vector := make([]float32, dimensions)
	for index := range vector {
		vector[index] = float32(int64(generator.next()%2001)-1000) / 1000
	}
	return vector
}

type testGenerator struct{ state uint64 }

func (generator *testGenerator) next() uint64 {
	value := generator.state
	value ^= value >> 12
	value ^= value << 25
	value ^= value >> 27
	generator.state = value
	return value * 0x2545f4914f6cdd1d
}

func exactTopK(entries []Entry, query []float32, limit int) []string {
	type score struct {
		id    string
		value float64
	}
	scores := make([]score, 0, len(entries))
	for _, entry := range entries {
		total := 0.0
		for dimension := range query {
			total = math.FMA(float64(query[dimension]), float64(entry.Vector[dimension]), total)
		}
		scores = append(scores, score{id: entry.ID, value: total})
	}
	sort.Slice(scores, func(left, right int) bool {
		return scores[left].value > scores[right].value || scores[left].value == scores[right].value && scores[left].id < scores[right].id
	})
	out := make([]string, minInt(limit, len(scores)))
	for index := range out {
		out[index] = scores[index].id
	}
	return out
}
