package hnsw

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"sort"
	"testing"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestPackedGlobalBuilderStreamsOneTopologyAcrossPhysicalRanges(t *testing.T) {
	for _, encoding := range []packedNavigationEncoding{packedNavigationFloat32, packedNavigationSignedInt8} {
		t.Run(string(encoding), func(t *testing.T) {
			graph := buildPackedGlobalFixture(t, encoding, 48)
			if graph.Count() != 48 || len(graph.offsets) != 48 || graph.AdjacencySlots() == 0 || graph.EstimatedResidentBytes() == 0 {
				t.Fatalf("packed global graph shape count=%d offsets=%d slots=%d bytes=%d", graph.Count(), len(graph.offsets), graph.AdjacencySlots(), graph.EstimatedResidentBytes())
			}
			if !hasPackedCrossRangeEdge(graph, 8) {
				t.Fatal("packed global topology has no level-zero edge across an eight-entry physical range")
			}
			result, err := graph.Search([]float32{1, 0, 0, 0}, SearchOptions{Limit: 10, Effort: 32, MaximumCandidates: 2_000})
			if err != nil {
				t.Fatal(err)
			}
			if result.Truncated || len(result.Candidates) != 10 || result.Candidates[0].ID != packedFixtureID(48) {
				t.Fatalf("packed global search = %+v", result)
			}
			if err := graph.Validate(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestPackedGlobalBuilderIsDeterministicAndPacked(t *testing.T) {
	for _, encoding := range []packedNavigationEncoding{packedNavigationFloat32, packedNavigationSignedInt8} {
		first := buildPackedGlobalFixture(t, encoding, 64)
		second := buildPackedGlobalFixture(t, encoding, 64)
		firstDigest := packedGlobalFixtureDigest(first)
		if secondDigest := packedGlobalFixtureDigest(second); firstDigest != secondDigest {
			t.Fatalf("packed %s topology is not deterministic: %s != %s", encoding, firstDigest, secondDigest)
		}
		want := map[packedNavigationEncoding]string{
			packedNavigationFloat32:    "d43dd28850184f0c7525a4747ffe9ce7195e184fd87909120d60ba15af7e907c",
			packedNavigationSignedInt8: "afd7608d31792f342b331557620355a985f775e306494e925bdb2dfecfbd240b",
		}[encoding]
		if firstDigest != want {
			t.Fatalf("packed %s fixture digest = %s, want %s", encoding, firstDigest, want)
		}
		expectedSlots := 0
		for _, level := range first.levels {
			expectedSlots += first.connectionLimit(0) + int(level)*first.connectionLimit(1)
		}
		if len(first.adjacency) != expectedSlots {
			t.Fatalf("packed %s adjacency slots = %d, want %d", encoding, len(first.adjacency), expectedSlots)
		}
		if encoding == packedNavigationFloat32 {
			if len(first.floatVectors) != 64*4 || len(first.int8Vectors) != 0 || len(first.int8Scales) != 0 {
				t.Fatalf("packed Float32 vectors float=%d int8=%d scales=%d", len(first.floatVectors), len(first.int8Vectors), len(first.int8Scales))
			}
		} else if len(first.int8Vectors) != 64*4 || len(first.int8Scales) != 64 || len(first.floatVectors) != 0 {
			t.Fatalf("packed int8 vectors float=%d int8=%d scales=%d", len(first.floatVectors), len(first.int8Vectors), len(first.int8Scales))
		}
	}
}

func TestPackedGlobalFloat32TopologyMatchesObjectGraph(t *testing.T) {
	configuration := packedFixtureConfiguration(indexmodel.MetricInnerProduct)
	entries := make([]Entry, 128)
	for index := range entries {
		value := float32(index + 1)
		entries[index] = Entry{ID: packedFixtureID(index + 1), Vector: []float32{value, float32(index%5) * 0.01, float32(index%7) * -0.01, 0.25}}
	}
	objectGraph, err := Build(entries, configuration)
	if err != nil {
		t.Fatal(err)
	}
	builder, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{Encoding: packedNavigationFloat32, ExpectedEntries: len(entries)})
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if err := builder.Add(context.Background(), entry.ID, entry.Vector); err != nil {
			t.Fatal(err)
		}
	}
	packedGraph, err := builder.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if packedGraph.entryPoint != objectGraph.entryPoint || packedGraph.maximumLevel != objectGraph.maximumLevel || len(packedGraph.ids) != len(objectGraph.nodes) {
		t.Fatalf("packed topology header entry=%d/%d level=%d/%d count=%d/%d", packedGraph.entryPoint, objectGraph.entryPoint, packedGraph.maximumLevel, objectGraph.maximumLevel, len(packedGraph.ids), len(objectGraph.nodes))
	}
	for index, objectNode := range objectGraph.nodes {
		if packedGraph.ids[index] != objectNode.id || packedGraph.levels[index] != objectNode.level {
			t.Fatalf("packed node %d identity or level differs", index)
		}
		for level := 0; level <= int(objectNode.level); level++ {
			packedNeighbors := packedGraph.neighbors(uint32(index), level)
			objectNeighbors := objectNode.neighbors[level]
			if fmt.Sprint(packedNeighbors) != fmt.Sprint(objectNeighbors) {
				t.Fatalf("packed node %d level %d neighbors = %v, want %v", index, level, packedNeighbors, objectNeighbors)
			}
		}
	}
}

func TestPackedGlobalBuilderConsumesProjectedNavigation(t *testing.T) {
	projection, err := newNavigationProjection(8, 4, "packed-global-projection-fixture")
	if err != nil {
		t.Fatal(err)
	}
	configuration := packedFixtureConfiguration(indexmodel.MetricInnerProduct)
	builder, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{Encoding: packedNavigationSignedInt8, ExpectedEntries: 32})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 32; index++ {
		input := []float32{float32(index + 1), 1, -1, 0.5, float32(index%3) - 1, 0.25, -0.5, 2}
		navigation, projectErr := projection.project(input)
		if projectErr != nil {
			t.Fatal(projectErr)
		}
		if err := builder.Add(context.Background(), packedFixtureID(index+1), navigation); err != nil {
			t.Fatal(err)
		}
	}
	graph, err := builder.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	query, err := projection.project([]float32{32, 1, -1, 0.5, 1, 0.25, -0.5, 2})
	if err != nil {
		t.Fatal(err)
	}
	result, err := graph.Search(query, SearchOptions{Limit: 5, Effort: 24, MaximumCandidates: 1_000})
	if err != nil {
		t.Fatal(err)
	}
	if result.Truncated || len(result.Candidates) != 5 {
		t.Fatalf("projected packed search = %+v", result)
	}
}

func TestPackedGlobalBuilderFailsClosedForOrderCancellationAndReuse(t *testing.T) {
	configuration := packedFixtureConfiguration(indexmodel.MetricInnerProduct)
	if _, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{Encoding: "UNKNOWN"}); err == nil {
		t.Fatal("packed builder accepted an unknown encoding")
	}
	if _, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{}); err == nil {
		t.Fatal("packed builder accepted a missing admitted population")
	}
	mips := configuration
	mips.NavigationMode = NavigationModeMIPSAugmentedL2
	if _, err := newPackedGlobalBuilder(mips, packedGlobalBuildOptions{}); err == nil {
		t.Fatal("packed builder accepted an unsupported navigation mode")
	}
	extended := configuration
	extended.CandidateExtension = true
	if _, err := newPackedGlobalBuilder(extended, packedGlobalBuildOptions{}); err == nil {
		t.Fatal("packed builder accepted candidate extension")
	}
	builder, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{ExpectedEntries: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := builder.Add(context.Background(), packedFixtureID(2), []float32{2, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	if err := builder.Add(context.Background(), packedFixtureID(1), []float32{1, 0, 0, 0}); err == nil {
		t.Fatal("packed builder accepted out-of-order identity")
	}
	if err := builder.Add(context.Background(), packedFixtureID(2), []float32{2, 0, 0, 0}); err == nil {
		t.Fatal("packed builder accepted duplicate identity")
	}
	if err := builder.Add(context.Background(), packedFixtureID(3), []float32{3, 0, 0, 0}); err == nil {
		t.Fatal("packed builder exceeded its admitted population")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := builder.Add(ctx, packedFixtureID(3), []float32{3, 0, 0, 0}); err == nil {
		t.Fatal("packed builder ignored cancellation")
	}
	graph, err := builder.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if graph.Count() != 1 {
		t.Fatalf("packed builder count = %d, want 1", graph.Count())
	}
	if _, err := builder.Finish(context.Background()); err == nil {
		t.Fatal("packed builder allowed a second finish")
	}
	if err := builder.Add(context.Background(), packedFixtureID(3), []float32{3, 0, 0, 0}); err == nil {
		t.Fatal("packed builder accepted an entry after finish")
	}
	empty, err := newPackedGlobalBuilder(configuration, packedGlobalBuildOptions{ExpectedEntries: 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := empty.Finish(context.Background()); err == nil {
		t.Fatal("packed builder published an empty graph")
	}
}

func TestPackedGlobalSearchSourceSupportsMetricsAndEligibility(t *testing.T) {
	for _, metric := range []indexmodel.Metric{indexmodel.MetricInnerProduct, indexmodel.MetricCosine, indexmodel.MetricSquaredL2} {
		for _, encoding := range []packedNavigationEncoding{packedNavigationFloat32, packedNavigationSignedInt8} {
			t.Run(string(metric)+"/"+string(encoding), func(t *testing.T) {
				builder, err := newPackedGlobalBuilder(packedFixtureConfiguration(metric), packedGlobalBuildOptions{Encoding: encoding, ExpectedEntries: 20})
				if err != nil {
					t.Fatal(err)
				}
				for index := 0; index < 20; index++ {
					vector := []float32{float32(index + 1), float32((index%5)+1) / 5, float32((index%3)+1) / 3, 0.25}
					if err := builder.Add(context.Background(), packedFixtureID(index+1), vector); err != nil {
						t.Fatal(err)
					}
				}
				graph, err := builder.Finish(context.Background())
				if err != nil {
					t.Fatal(err)
				}
				query := []float32{7, 0.4, 0.8, 0.25}
				source, err := graph.newSearchSource(query)
				if err != nil {
					t.Fatal(err)
				}
				type expectedCandidate struct {
					id    string
					score float64
				}
				expected := make([]expectedCandidate, 0, 10)
				for index := range graph.ids {
					if index%2 != 0 {
						continue
					}
					score, err := source.score(uint32(index))
					if err != nil {
						t.Fatal(err)
					}
					expected = append(expected, expectedCandidate{id: graph.ids[index].String(), score: score})
				}
				sort.Slice(expected, func(left, right int) bool {
					return expected[left].score > expected[right].score || expected[left].score == expected[right].score && expected[left].id < expected[right].id
				})
				result, err := graph.Search(query, SearchOptions{
					Limit: 5, Effort: 20, MaximumCandidates: 1_000,
					Eligible: func(id string) bool {
						for index := 0; index < 20; index += 2 {
							if id == packedFixtureID(index+1) {
								return true
							}
						}
						return false
					},
				})
				if err != nil {
					t.Fatal(err)
				}
				if result.Truncated || len(result.Candidates) != 5 {
					t.Fatalf("packed metric search = %+v", result)
				}
				for index := range result.Candidates {
					if result.Candidates[index].ID != expected[index].id || result.Candidates[index].Score != expected[index].score {
						t.Fatalf("packed metric candidate[%d] = %+v, want %+v", index, result.Candidates[index], expected[index])
					}
				}
			})
		}
	}
}

func TestPackedGlobalUpperLayerBeamIsBoundedAndDeterministic(t *testing.T) {
	graph := buildPackedGlobalFixture(t, packedNavigationFloat32, 256)
	query := []float32{200, 0.02, -0.03, 0.25}
	options := SearchOptions{Limit: 32, Effort: 64, MaximumCandidates: 10_000}
	regular, err := graph.SearchContext(context.Background(), query, options)
	if err != nil {
		t.Fatal(err)
	}
	beamOne, err := graph.searchContextWithUpperBeam(context.Background(), query, options, 1)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(regular) != fmt.Sprint(beamOne) {
		t.Fatalf("upper beam one changed regular search: regular=%+v beam=%+v", regular, beamOne)
	}
	first, err := graph.searchContextWithUpperBeam(context.Background(), query, options, 16)
	if err != nil {
		t.Fatal(err)
	}
	second, err := graph.searchContextWithUpperBeam(context.Background(), query, options, 16)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(first) != fmt.Sprint(second) || first.Truncated || first.Examined > options.MaximumCandidates || first.UniqueNodes > first.Examined || len(first.Candidates) != options.Limit {
		t.Fatalf("bounded upper beam results first=%+v second=%+v", first, second)
	}
	if _, err := graph.searchContextWithUpperBeam(context.Background(), query, options, int(MaximumConstructionEffort)+1); err == nil {
		t.Fatal("packed upper beam accepted an oversized beam")
	}
}

func TestPackedGlobalReservationPreservesWorkingMemoryCeiling(t *testing.T) {
	int8Configuration := DefaultConfiguration(256, indexmodel.MetricInnerProduct).Normalized()
	int8Bytes, err := estimatePackedGlobalReservedBytes(1_000_000, int8Configuration, packedNavigationSignedInt8)
	if err != nil {
		t.Fatal(err)
	}
	if int8Bytes+packedGlobalFeasibilityWorkspaceBytes > maximumPackedGlobalFeasibilityBytes {
		t.Fatalf("one-million-entry signed-int8 estimate = %d plus workspace, ceiling %d", int8Bytes, maximumPackedGlobalFeasibilityBytes)
	}
	floatConfiguration := DefaultConfiguration(768, indexmodel.MetricInnerProduct).Normalized()
	floatBytes, err := estimatePackedGlobalReservedBytes(1_000_000, floatConfiguration, packedNavigationFloat32)
	if err != nil {
		t.Fatal(err)
	}
	if floatBytes+packedGlobalFeasibilityWorkspaceBytes <= maximumPackedGlobalFeasibilityBytes {
		t.Fatalf("one-million-entry Float32 estimate = %d unexpectedly fits ceiling %d", floatBytes, maximumPackedGlobalFeasibilityBytes)
	}
	if _, err := newPackedGlobalBuilder(floatConfiguration, packedGlobalBuildOptions{Encoding: packedNavigationFloat32, ExpectedEntries: 1_000_000}); err == nil {
		t.Fatal("packed builder admitted an oversized full-dimensional reservation")
	}
}

func TestPackedGlobalSearchPreservesHardCandidateBudget(t *testing.T) {
	graph := buildPackedGlobalFixture(t, packedNavigationSignedInt8, 32)
	result, err := graph.Search([]float32{1, 0, 0, 0}, SearchOptions{Limit: 10, Effort: 16, MaximumCandidates: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Truncated || result.Examined != 1 || len(result.Candidates) != 0 {
		t.Fatalf("packed hard-budget result = %+v", result)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := graph.SearchContext(ctx, []float32{1, 0, 0, 0}, SearchOptions{Limit: 1, Effort: 4}); err == nil {
		t.Fatal("packed search ignored cancellation")
	}
}

func buildPackedGlobalFixture(t *testing.T, encoding packedNavigationEncoding, count int) *packedGlobalGraph {
	t.Helper()
	builder, err := newPackedGlobalBuilder(packedFixtureConfiguration(indexmodel.MetricInnerProduct), packedGlobalBuildOptions{Encoding: encoding, ExpectedEntries: count})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < count; index++ {
		value := float32(index + 1)
		vector := []float32{value, float32(index%5) * 0.01, float32(index%7) * -0.01, 0.25}
		if err := builder.Add(context.Background(), packedFixtureID(index+1), vector); err != nil {
			t.Fatal(err)
		}
	}
	graph, err := builder.Finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

func packedFixtureConfiguration(metric indexmodel.Metric) Configuration {
	configuration := DefaultConfiguration(4, metric)
	configuration.MaximumConnections = 4
	configuration.ConstructionEffort = 16
	configuration.NeighborSelectionMode = NeighborSelectionDiversified
	configuration.NavigationMode = NavigationModeDirectMetric
	return configuration.Normalized()
}

func packedFixtureID(value int) string {
	return fmt.Sprintf("00000000-0000-0000-0000-%012d", value)
}

func hasPackedCrossRangeEdge(graph *packedGlobalGraph, rangeSize int) bool {
	for index := range graph.ids {
		for _, neighbor := range graph.neighbors(uint32(index), 0) {
			if index/rangeSize != int(neighbor)/rangeSize {
				return true
			}
		}
	}
	return false
}

func packedGlobalFixtureDigest(graph *packedGlobalGraph) string {
	hasher := sha256.New()
	var raw [8]byte
	_, _ = hasher.Write([]byte(graph.encoding))
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.MaximumConnections)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.MaximumBaseConnections())
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.ConstructionEffort)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.entryPoint)
	_, _ = hasher.Write(raw[:4])
	_, _ = hasher.Write([]byte{graph.maximumLevel})
	for _, id := range graph.ids {
		_, _ = hasher.Write(id[:])
	}
	_, _ = hasher.Write(graph.levels)
	for _, offset := range graph.offsets {
		binary.LittleEndian.PutUint32(raw[:4], offset)
		_, _ = hasher.Write(raw[:4])
	}
	for _, neighbor := range graph.adjacency {
		binary.LittleEndian.PutUint32(raw[:4], neighbor)
		_, _ = hasher.Write(raw[:4])
	}
	for _, value := range graph.floatVectors {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(value))
		_, _ = hasher.Write(raw[:4])
	}
	for _, value := range graph.int8Vectors {
		_, _ = hasher.Write([]byte{byte(value)})
	}
	for _, scale := range graph.int8Scales {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(scale))
		_, _ = hasher.Write(raw[:4])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func TestPackedGlobalNeighborListsRemainSorted(t *testing.T) {
	graph := buildPackedGlobalFixture(t, packedNavigationFloat32, 40)
	for index := range graph.ids {
		for level := 0; level <= int(graph.levels[index]); level++ {
			neighbors := graph.neighbors(uint32(index), level)
			if !sort.SliceIsSorted(neighbors, func(left, right int) bool { return neighbors[left] < neighbors[right] }) {
				t.Fatalf("neighbors node=%d level=%d are not sorted: %v", index, level, neighbors)
			}
		}
	}
}
