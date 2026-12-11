package vamana

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"
	"testing"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestConfigurationAndAdmissionAreBounded(t *testing.T) {
	configuration := defaultConfiguration(768, indexmodel.MetricInnerProduct)
	configuration.Degree = 64
	configuration.ConstructionListSize = 400
	if err := configuration.validate(); err != nil {
		t.Fatal(err)
	}
	reserved, err := estimateReservedBytes(100_000, configuration)
	if err != nil {
		t.Fatal(err)
	}
	if reserved+feasibilityWorkspaceBytes > maximumFeasibilityBytes {
		t.Fatalf("100k reservation = %d plus workspace; want admitted", reserved)
	}
	if _, err := newBuilder(configuration, buildOptions{ExpectedEntries: 1_000_000}); !errors.Is(err, errInvalidConfiguration) {
		t.Fatalf("million-vector full-dimensional builder error = %v; want admission rejection", err)
	}

	invalid := configuration
	invalid.Degree = maximumDegree + 1
	if err := invalid.validate(); !errors.Is(err, errInvalidConfiguration) {
		t.Fatalf("degree validation error = %v", err)
	}
	invalid = configuration
	invalid.Alpha = math.NaN()
	if err := invalid.validate(); !errors.Is(err, errInvalidConfiguration) {
		t.Fatalf("alpha validation error = %v", err)
	}
}

func TestGraphIsDeterministicReachableAndPinned(t *testing.T) {
	first := buildFixtureGraph(t, 320, 24)
	second := buildFixtureGraph(t, 320, 24)
	if err := first.validate(); err != nil {
		t.Fatal(err)
	}
	if len(first.reachable()) != first.count() {
		t.Fatalf("reachable = %d; want %d", len(first.reachable()), first.count())
	}
	firstDigest := fixtureDigest(first)
	secondDigest := fixtureDigest(second)
	if firstDigest != secondDigest {
		t.Fatalf("deterministic digest mismatch: %s != %s", firstDigest, secondDigest)
	}
	const expected = "c2c7d369a0d4a058ffa7ab45bb42ac3545a2b53ce49e3260fa74fa70348fc2a9"
	if firstDigest != expected {
		t.Fatalf("fixture digest = %s; want %s", firstDigest, expected)
	}
}

func TestSearchIsBoundedAuthorizedEligibleAndCancelable(t *testing.T) {
	graph := buildFixtureGraph(t, 256, 20)
	query := append([]float32(nil), graph.vector(17)...)
	result, err := graph.search(query, searchOptions{Limit: 20, Effort: 100, MaximumCandidates: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	if result.Truncated || len(result.Candidates) != 20 {
		t.Fatalf("result = %+v", result)
	}
	if result.Candidates[0].ID != graph.ids[17].String() {
		t.Fatalf("top candidate = %s; want query identity %s", result.Candidates[0].ID, graph.ids[17])
	}
	if result.Examined != result.UniqueNodes {
		t.Fatalf("examined = %d unique = %d; each node should be scored once", result.Examined, result.UniqueNodes)
	}

	denied := graph.ids[17].String()
	authorized, err := graph.search(query, searchOptions{
		Limit: 20, Effort: 100, MaximumCandidates: 10_000,
		Authorize: func(id string) bool { return id != denied },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, candidate := range authorized.Candidates {
		if candidate.ID == denied {
			t.Fatal("denied identity was returned")
		}
	}

	eligibleID := authorized.Candidates[len(authorized.Candidates)-1].ID
	eligible, err := graph.search(query, searchOptions{
		Limit: 5, Effort: 100, MaximumCandidates: 10_000,
		Eligible: func(id string) bool { return id == eligibleID },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(eligible.Candidates) != 1 || eligible.Candidates[0].ID != eligibleID {
		t.Fatalf("eligible candidates = %+v", eligible.Candidates)
	}

	truncated, err := graph.search(query, searchOptions{Limit: 10, Effort: 20, MaximumCandidates: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !truncated.Truncated || truncated.Examined != 1 {
		t.Fatalf("truncated result = %+v", truncated)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := graph.searchContext(ctx, query, searchOptions{Limit: 10, Effort: 20}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled search error = %v", err)
	}
}

func TestBuildHonorsCancellation(t *testing.T) {
	configuration := defaultConfiguration(8, indexmodel.MetricInnerProduct)
	configuration.Degree = 8
	configuration.ConstructionListSize = 16
	builder, err := newBuilder(configuration, buildOptions{ExpectedEntries: 32})
	if err != nil {
		t.Fatal(err)
	}
	for index, id := range fixtureIDs(32) {
		if err := builder.add(context.Background(), id.String(), fixtureVector(index, 8)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := builder.finish(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled build error = %v", err)
	}
}

func TestBuilderRejectsUnsortedAndIncompletePopulation(t *testing.T) {
	configuration := defaultConfiguration(4, indexmodel.MetricInnerProduct)
	configuration.Degree = 4
	configuration.ConstructionListSize = 8
	builder, err := newBuilder(configuration, buildOptions{ExpectedEntries: 2})
	if err != nil {
		t.Fatal(err)
	}
	ids := fixtureIDs(2)
	if err := builder.add(context.Background(), ids[1].String(), []float32{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	if err := builder.add(context.Background(), ids[0].String(), []float32{4, 3, 2, 1}); !errors.Is(err, errInvalidEntry) {
		t.Fatalf("unsorted add error = %v", err)
	}
	if _, err := builder.finish(context.Background()); !errors.Is(err, errInvalidEntry) {
		t.Fatalf("incomplete finish error = %v", err)
	}
}

func buildFixtureGraph(t *testing.T, count, dimensions int) *graph {
	t.Helper()
	configuration := defaultConfiguration(uint32(dimensions), indexmodel.MetricInnerProduct)
	configuration.Degree = 16
	configuration.ConstructionListSize = 48
	configuration.Alpha = 1.2
	configuration.Passes = 2
	builder, err := newBuilder(configuration, buildOptions{ExpectedEntries: count})
	if err != nil {
		t.Fatal(err)
	}
	ids := fixtureIDs(count)
	for index, id := range ids {
		vector := fixtureVector(index, dimensions)
		if err := builder.add(context.Background(), id.String(), vector); err != nil {
			t.Fatal(err)
		}
	}
	graph, err := builder.finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

func fixtureIDs(count int) []uuid.UUID {
	namespace := uuid.MustParse("0ed45b08-af4a-529c-9d5c-7a2622e9fd52")
	ids := make([]uuid.UUID, count)
	for index := range ids {
		ids[index] = uuid.NewSHA1(namespace, []byte(fmt.Sprintf("vamana-fixture-%06d", index)))
	}
	sort.Slice(ids, func(left, right int) bool { return compareUUID(ids[left], ids[right]) < 0 })
	return ids
}

func fixtureVector(index, dimensions int) []float32 {
	state := splitmix64(uint64(index + 1))
	vector := make([]float32, dimensions)
	for dimension := range vector {
		state = splitmix64(state + uint64(dimension))
		vector[dimension] = float32(int64(state%2001)-1000) / 1000
	}
	return vector
}

func fixtureDigest(graph *graph) string {
	hasher := sha256.New()
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Dimensions)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Degree)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.ConstructionListSize)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint64(raw[:], math.Float64bits(graph.configuration.Alpha))
	_, _ = hasher.Write(raw[:])
	binary.LittleEndian.PutUint32(raw[:4], graph.entryPoint)
	_, _ = hasher.Write(raw[:4])
	for index, id := range graph.ids {
		_, _ = hasher.Write(id[:])
		binary.LittleEndian.PutUint32(raw[:4], graph.mandatory[index])
		_, _ = hasher.Write(raw[:4])
		for _, neighbor := range graph.neighbors(uint32(index)) {
			binary.LittleEndian.PutUint32(raw[:4], neighbor)
			_, _ = hasher.Write(raw[:4])
		}
		raw[0] = 0xff
		_, _ = hasher.Write(raw[:1])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}
