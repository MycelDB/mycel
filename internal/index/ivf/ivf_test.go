package ivf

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
	if err := configuration.validate(100_000); err != nil {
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
		t.Fatalf("million-vector full-dimensional builder error = %v; want rejection", err)
	}
	invalid := configuration
	invalid.Lists = 8
	if err := invalid.validate(100_000); !errors.Is(err, errInvalidConfiguration) {
		t.Fatalf("list validation error = %v", err)
	}
	invalid = configuration
	invalid.TrainingSamples = invalid.Lists - 1
	if err := invalid.validate(100_000); !errors.Is(err, errInvalidConfiguration) {
		t.Fatalf("training sample validation error = %v", err)
	}
}

func TestGraphIsDeterministicAndPinned(t *testing.T) {
	first := buildFixtureGraph(t, 512, 24)
	second := buildFixtureGraph(t, 512, 24)
	if err := first.validate(); err != nil {
		t.Fatal(err)
	}
	for list := 0; list < int(first.configuration.Lists); list++ {
		if first.listPopulation(list) == 0 {
			t.Fatalf("list %d is empty", list)
		}
	}
	firstDigest := fixtureDigest(first)
	secondDigest := fixtureDigest(second)
	if firstDigest != secondDigest {
		t.Fatalf("deterministic digest mismatch: %s != %s", firstDigest, secondDigest)
	}
	const expected = "dcfc56a22ec3a61fc58bb00cc219c37a732c14c6aad432b4380170830966d0d6"
	if firstDigest != expected {
		t.Fatalf("fixture digest = %s; want %s", firstDigest, expected)
	}
}

func TestSearchIsBoundedAuthorizedEligibleAndCancelable(t *testing.T) {
	graph := buildFixtureGraph(t, 512, 24)
	queryID := graph.ids[37]
	query := append([]float32(nil), graph.vector(37)...)
	result, err := graph.search(query, searchOptions{Limit: 20, CandidateLimit: 100, NProbe: int(graph.configuration.Lists), MaximumCandidates: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	if result.Truncated || result.Candidates[0].ID != queryID.String() || result.Examined != uint64(graph.count()) || result.UniqueNodes != result.Examined {
		t.Fatalf("search result = %+v", result)
	}

	denied := queryID.String()
	authorized, err := graph.search(query, searchOptions{
		Limit: 20, CandidateLimit: 100, NProbe: int(graph.configuration.Lists), MaximumCandidates: 10_000,
		Authorize: func(id string) bool { return id != denied },
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range authorized.Candidates {
		if item.ID == denied {
			t.Fatal("denied identity was returned")
		}
	}
	eligibleID := authorized.Candidates[len(authorized.Candidates)-1].ID
	eligible, err := graph.search(query, searchOptions{
		Limit: 5, CandidateLimit: 100, NProbe: int(graph.configuration.Lists), MaximumCandidates: 10_000,
		Eligible: func(id string) bool { return id == eligibleID },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(eligible.Candidates) != 1 || eligible.Candidates[0].ID != eligibleID {
		t.Fatalf("eligible candidates = %+v", eligible.Candidates)
	}

	truncated, err := graph.search(query, searchOptions{Limit: 10, CandidateLimit: 20, NProbe: int(graph.configuration.Lists), MaximumCandidates: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !truncated.Truncated || truncated.Examined != 1 {
		t.Fatalf("truncated result = %+v", truncated)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := graph.searchContext(ctx, query, searchOptions{Limit: 10, CandidateLimit: 20, NProbe: 4}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled search error = %v", err)
	}
}

func TestBuildHonorsCancellationAndSortedPopulation(t *testing.T) {
	configuration := fixtureConfiguration(24)
	configuration.TrainingSamples = 32
	builder, err := newBuilder(configuration, buildOptions{ExpectedEntries: 32})
	if err != nil {
		t.Fatal(err)
	}
	ids := fixtureIDs(32)
	if err := builder.add(context.Background(), ids[1].String(), fixtureVector(1, 24)); err != nil {
		t.Fatal(err)
	}
	if err := builder.add(context.Background(), ids[0].String(), fixtureVector(0, 24)); !errors.Is(err, errInvalidEntry) {
		t.Fatalf("unsorted add error = %v", err)
	}

	builder, err = newBuilder(configuration, buildOptions{ExpectedEntries: 32})
	if err != nil {
		t.Fatal(err)
	}
	for index, id := range ids {
		if err := builder.add(context.Background(), id.String(), fixtureVector(index, 24)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := builder.finish(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled build error = %v", err)
	}
}

func (value *graph) count() int { return len(value.ids) }

func buildFixtureGraph(t *testing.T, count, dimensions int) *graph {
	t.Helper()
	configuration := fixtureConfiguration(dimensions)
	builder, err := newBuilder(configuration, buildOptions{ExpectedEntries: count})
	if err != nil {
		t.Fatal(err)
	}
	for index, id := range fixtureIDs(count) {
		if err := builder.add(context.Background(), id.String(), fixtureVector(index, dimensions)); err != nil {
			t.Fatal(err)
		}
	}
	graph, err := builder.finish(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return graph
}

func fixtureConfiguration(dimensions int) configuration {
	return configuration{Dimensions: uint32(dimensions), Metric: indexmodel.MetricInnerProduct, Lists: 16, TrainingSamples: 128, TrainingIterations: 4}
}

func fixtureIDs(count int) []uuid.UUID {
	namespace := uuid.MustParse("80910747-8633-50bb-a597-6e1e069ce0ef")
	ids := make([]uuid.UUID, count)
	for index := range ids {
		ids[index] = uuid.NewSHA1(namespace, []byte(fmt.Sprintf("ivf-fixture-%06d", index)))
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
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.Lists)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.TrainingSamples)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], graph.configuration.TrainingIterations)
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint64(raw[:], math.Float64bits(graph.maximumNormSquared))
	_, _ = hasher.Write(raw[:])
	for _, component := range graph.centroids {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(component))
		_, _ = hasher.Write(raw[:4])
	}
	for _, offset := range graph.offsets {
		binary.LittleEndian.PutUint32(raw[:4], offset)
		_, _ = hasher.Write(raw[:4])
	}
	for _, id := range graph.ids {
		_, _ = hasher.Write(id[:])
	}
	return hex.EncodeToString(hasher.Sum(nil))
}
