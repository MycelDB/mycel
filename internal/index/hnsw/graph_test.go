package hnsw

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"testing"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestConfigurationDefaultsAndBounds(t *testing.T) {
	configuration := (Configuration{Dimensions: 8, Metric: indexmodel.MetricInnerProduct}).Normalized()
	if configuration.MaximumConnections != DefaultMaximumConnections || configuration.ConstructionEffort != DefaultConstructionEffort || configuration.NeighborSelectionMode != NeighborSelectionDiversified || configuration.NavigationMode != NavigationModeDirectMetric || configuration.CandidateExtension {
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
		{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 16, ConstructionEffort: 200, NeighborSelectionMode: "INVALID"},
		{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 16, maximumBaseConnections: 15, ConstructionEffort: 200},
		{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 16, maximumBaseConnections: 33, ConstructionEffort: 200},
		{Dimensions: 8, Metric: indexmodel.MetricInnerProduct, MaximumConnections: 16, ConstructionEffort: 200, NavigationMode: "INVALID"},
	} {
		if err := invalid.Validate(); err == nil {
			t.Fatalf("Validate() accepted %+v", invalid)
		}
	}
}

func TestMaximumBaseConnectionsSupportsControlledMAnd2MTuning(t *testing.T) {
	configuration := DefaultConfiguration(8, indexmodel.MetricInnerProduct)
	if got := configuration.MaximumBaseConnections(); got != 2*configuration.MaximumConnections {
		t.Fatalf("default M0 = %d, want %d", got, 2*configuration.MaximumConnections)
	}
	configuration = configuration.WithMaximumBaseConnections(configuration.MaximumConnections)
	if err := configuration.Validate(); err != nil {
		t.Fatal(err)
	}
	if got := configuration.MaximumBaseConnections(); got != configuration.MaximumConnections {
		t.Fatalf("controlled M0 = %d, want M=%d", got, configuration.MaximumConnections)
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

func TestSearchContextStopsTraversalAfterCancellation(t *testing.T) {
	graph, err := Build(testEntries(512, 8, 117), DefaultConfiguration(8, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	_, err = graph.SearchContext(ctx, testVector(8, 119), SearchOptions{
		Limit: 20, Effort: 200, MaximumCandidates: 10_000,
		Authorize: func(string) bool {
			calls++
			if calls == 4 {
				cancel()
			}
			return true
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("SearchContext() error = %v, want context.Canceled", err)
	}
	if calls < 4 {
		t.Fatalf("authorization calls = %d, want cancellation during traversal", calls)
	}
}

func TestDiversifiedNeighborSelectionPrefersDistinctDirections(t *testing.T) {
	configuration := DefaultConfiguration(2, indexmodel.MetricCosine)
	configuration.MaximumConnections = 4
	configuration.ConstructionEffort = 16
	graph := &Graph{configuration: configuration.Normalized()}
	angles := []float64{10, 11, -20}
	for index, angle := range angles {
		radians := angle * math.Pi / 180
		graph.nodes = append(graph.nodes, node{
			id:     uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("selection-%d", index))),
			vector: []float32{float32(math.Cos(radians)), float32(math.Sin(radians))},
			level:  0, neighbors: [][]uint32{{}},
		})
	}
	query := []float32{1, 0}
	candidates := make([]scoredNode, len(graph.nodes))
	for index := range graph.nodes {
		candidates[index] = scoredNode{index: uint32(index), score: vectorScore(indexmodel.MetricCosine, query, graph.nodes[index].vector)}
	}
	selected := graph.selectNeighbors(query, 0, candidates, 0, 2, uint32(len(graph.nodes)))
	if len(selected) != 2 || selected[0].index != 0 || selected[1].index != 2 {
		t.Fatalf("diversified selection = %+v, want directions 0 and 2", selected)
	}
	selected = graph.selectNeighbors(query, 0, candidates, 0, 3, uint32(len(graph.nodes)))
	if len(selected) != 3 || selected[2].index != 1 {
		t.Fatalf("retained-pruned selection = %+v, want pruned candidate 1 last", selected)
	}
	graph.nodes[0].neighbors[0] = []uint32{2}
	extended := graph.extendCandidates(query, 0, candidates[:2], 0, 3, uint32(len(graph.nodes)))
	foundExtended := false
	for _, candidate := range extended {
		foundExtended = foundExtended || candidate.index == 2
	}
	if !foundExtended || len(extended) > 3 {
		t.Fatalf("extended candidates = %+v, want bounded neighbor 2", extended)
	}

	nearest := graph.configuration
	nearest.NeighborSelectionMode = NeighborSelectionNearest
	graph.configuration = nearest
	selected = graph.selectNeighbors(query, 0, candidates, 0, 2, uint32(len(graph.nodes)))
	if len(selected) != 2 || selected[0].index != 0 || selected[1].index != 1 {
		t.Fatalf("nearest selection = %+v, want candidates 0 and 1", selected)
	}
}

func TestConstructionUsesLevelSpecificBoundsAndReciprocalLinks(t *testing.T) {
	configuration := Configuration{
		Dimensions: 8, Metric: indexmodel.MetricInnerProduct,
		MaximumConnections: 4, ConstructionEffort: 32,
	}
	graph, err := Build(testEntries(512, 8, 35), configuration)
	if err != nil {
		t.Fatal(err)
	}
	observedBaseExpansion := false
	for index, value := range graph.nodes {
		for level, neighbors := range value.neighbors {
			limit := int(configuration.MaximumConnections)
			if level == 0 {
				limit = int(configuration.MaximumBaseConnections())
				if len(neighbors) > int(configuration.MaximumConnections) {
					observedBaseExpansion = true
				}
			}
			if len(neighbors) > limit {
				t.Fatalf("node %d level %d degree = %d, want <= %d", index, level, len(neighbors), limit)
			}
			for _, neighbor := range neighbors {
				if neighbor == uint32(index) {
					t.Fatalf("node %d has a self-link", index)
				}
			}
		}
	}
	if !observedBaseExpansion {
		t.Fatal("construction never used capacity above upper-level M")
	}
	if got := len(graph.levelZeroReachable()); got != len(graph.nodes) {
		t.Fatalf("level-zero reachable = %d, want %d", got, len(graph.nodes))
	}
}

func TestTargetedConnectivityRepairTouchesOnlyConnectorNodes(t *testing.T) {
	configuration := Configuration{
		Dimensions: 2, Metric: indexmodel.MetricSquaredL2,
		MaximumConnections: 4, ConstructionEffort: 16,
	}.Normalized()
	graph := &Graph{configuration: configuration, entryPoint: 0}
	vectors := [][]float32{{0, 0}, {0, 1}, {0, 2}, {10, 0}, {10, 1}, {10, 2}}
	neighbors := [][]uint32{{1}, {0, 2}, {1}, {4}, {3, 5}, {4}}
	for index := range vectors {
		graph.nodes = append(graph.nodes, node{
			id:     uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("repair-%d", index))),
			vector: vectors[index], level: 0, neighbors: [][]uint32{append([]uint32(nil), neighbors[index]...)},
		})
	}
	before := make([]string, len(graph.nodes))
	for index := range graph.nodes {
		before[index] = fmt.Sprint(graph.nodes[index].neighbors[0])
	}
	if err := graph.repairLevelZeroReachability(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(graph.levelZeroReachable()); got != len(graph.nodes) {
		t.Fatalf("reachable = %d, want %d", got, len(graph.nodes))
	}
	changed := 0
	for index := range graph.nodes {
		if before[index] != fmt.Sprint(graph.nodes[index].neighbors[0]) {
			changed++
		}
		if len(graph.nodes[index].neighbors[0]) > int(configuration.MaximumBaseConnections()) {
			t.Fatalf("node %d exceeds M0", index)
		}
	}
	if changed != 2 {
		t.Fatalf("repair changed %d nodes, want exactly two connector nodes", changed)
	}
}

func TestConnectivityRepairDoesNotPruneNewlyReachedComponent(t *testing.T) {
	configuration := (Configuration{
		Dimensions: 2, Metric: indexmodel.MetricSquaredL2,
		MaximumConnections: 4, ConstructionEffort: 16,
	}).Normalized().WithMaximumBaseConnections(4)
	graph := &Graph{configuration: configuration, entryPoint: 0}
	vectors := [][]float32{{0, 0}, {0, 1}, {10, 0}, {10, 1}, {11, 0}, {11, 1}, {12, 0}}
	neighbors := [][]uint32{{1}, {0}, {3, 4, 5, 6}, {2}, {2}, {2}, {2}}
	for index := range vectors {
		graph.nodes = append(graph.nodes, node{
			id:     uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("bounded-repair-%d", index))),
			vector: vectors[index], level: 0, neighbors: [][]uint32{append([]uint32(nil), neighbors[index]...)},
		})
	}
	beforeTarget := fmt.Sprint(graph.nodes[2].neighbors[0])
	if err := graph.repairLevelZeroReachability(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := len(graph.levelZeroReachable()); got != len(graph.nodes) {
		t.Fatalf("reachable = %d, want %d", got, len(graph.nodes))
	}
	if got := fmt.Sprint(graph.nodes[2].neighbors[0]); got != beforeTarget {
		t.Fatalf("full target adjacency changed from %s to %s", beforeTarget, got)
	}
}

func TestMetricAwareNavigationModesAreBoundedAndDeterministic(t *testing.T) {
	entries := testEntries(128, 8, 37)
	mips := DefaultConfiguration(8, indexmodel.MetricInnerProduct)
	mips.NavigationMode = NavigationModeMIPSAugmentedL2
	left, err := Build(entries, mips)
	if err != nil {
		t.Fatal(err)
	}
	right, err := Build(append([]Entry(nil), entries...), mips)
	if err != nil {
		t.Fatal(err)
	}
	if graphSignature(left) != graphSignature(right) {
		t.Fatal("MIPS topology is not deterministic")
	}
	maximumNorm := 0.0
	for _, entry := range entries {
		maximumNorm = math.Max(maximumNorm, math.Sqrt(vectorSquaredNorm(entry.Vector)))
	}
	if math.Abs(left.navigationNormalization-maximumNorm) > 1e-12 {
		t.Fatalf("navigation normalization = %g, want %g", left.navigationNormalization, maximumNorm)
	}
	for _, value := range left.nodes {
		if math.IsNaN(value.navigationAux) || value.navigationAux < 0 || value.navigationAux > 1 {
			t.Fatalf("navigation auxiliary value = %g", value.navigationAux)
		}
	}
	query := testVector(8, 41)
	result, err := left.Search(query, SearchOptions{Limit: 10, Effort: 128, MaximumCandidates: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	vectors := make(map[string][]float32, len(entries))
	for _, entry := range entries {
		vectors[entry.ID] = entry.Vector
	}
	for _, candidate := range result.Candidates {
		if want := vectorScore(indexmodel.MetricInnerProduct, query, vectors[candidate.ID]); candidate.Score != want {
			t.Fatalf("candidate score = %g, want authoritative inner product %g", candidate.Score, want)
		}
	}
	cosine := DefaultConfiguration(8, indexmodel.MetricCosine)
	cosine.NavigationMode = NavigationModeNormalizedCosine
	if _, err := Build(entries, cosine); err != nil {
		t.Fatalf("normalized cosine Build() error = %v", err)
	}
	invalid := DefaultConfiguration(8, indexmodel.MetricSquaredL2)
	invalid.NavigationMode = NavigationModeMIPSAugmentedL2
	if err := invalid.Validate(); err == nil {
		t.Fatal("Validate() accepted MIPS navigation for squared L2")
	}
}

func TestBuildOwnedContextConsumesVectorsWithoutChangingTopology(t *testing.T) {
	entries := testEntries(64, 8, 38)
	copied := make([]Entry, len(entries))
	for index := range entries {
		copied[index] = Entry{ID: entries[index].ID, Vector: append([]float32(nil), entries[index].Vector...)}
	}
	configuration := DefaultConfiguration(8, indexmodel.MetricInnerProduct)
	reference, err := Build(entries, configuration)
	if err != nil {
		t.Fatal(err)
	}
	owned, err := BuildOwnedContext(context.Background(), copied, configuration)
	if err != nil {
		t.Fatal(err)
	}
	if graphSignature(reference) != graphSignature(owned) {
		t.Fatal("owned construction changed deterministic topology")
	}
	for index := range copied {
		if copied[index].Vector != nil {
			t.Fatalf("owned entry %d retained its vector", index)
		}
	}
}

func TestBuildContextHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := BuildContext(ctx, testEntries(32, 8, 39), DefaultConfiguration(8, indexmodel.MetricInnerProduct)); err != context.Canceled {
		t.Fatalf("BuildContext() error = %v, want context.Canceled", err)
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
