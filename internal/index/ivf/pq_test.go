package ivf

import (
	"context"
	"errors"
	"math"
	"testing"

	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

func TestPQConfigurationAdmissionAndProjectionAreBounded(t *testing.T) {
	source := buildFixtureGraph(t, 512, 24)
	configuration := pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}
	if err := configuration.validate(source); err != nil {
		t.Fatal(err)
	}
	reserved, err := estimatePQBuildReservedBytes(source, configuration)
	if err != nil {
		t.Fatal(err)
	}
	if reserved > maximumFeasibilityBytes {
		t.Fatalf("fixture build reservation = %d; want admitted", reserved)
	}
	coarse := defaultConfiguration(768, indexmodel.MetricInnerProduct)
	resident, err := estimatePQResidentBytes(1_000_000, coarse, pqConfiguration{Subquantizers: 96, TrainingSamples: 4096, TrainingIterations: 4})
	if err != nil {
		t.Fatal(err)
	}
	if resident+feasibilityWorkspaceBytes > maximumFeasibilityBytes {
		t.Fatalf("million-vector IVF-PQ projection = %d plus workspace; want admitted", resident)
	}
	invalid := configuration
	invalid.Subquantizers = 7
	if err := invalid.validate(source); err == nil {
		t.Fatal("non-divisible subquantizers were accepted")
	}
	cosine := *source
	cosine.configuration.Metric = indexmodel.MetricCosine
	if err := configuration.validate(&cosine); err == nil {
		t.Fatal("non-inner-product qualification source was accepted")
	}
}

func TestPQGraphIsDeterministicAndPinned(t *testing.T) {
	configuration := pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}
	first, err := buildPQ(context.Background(), buildFixtureGraph(t, 512, 24), configuration, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := buildPQ(context.Background(), buildFixtureGraph(t, 512, 24), configuration, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(first.codes) != 512*8 || len(first.codebooks) != 8*pqCodewords*3 || len(first.centroids) != 16*25 {
		t.Fatalf("unexpected PQ shape: codes=%d codebooks=%d centroids=%d", len(first.codes), len(first.codebooks), len(first.centroids))
	}
	for _, value := range first.codebooks {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			t.Fatal("PQ codebook contains a non-finite value")
		}
	}
	if first.digest() != second.digest() {
		t.Fatalf("deterministic PQ digest mismatch: %s != %s", first.digest(), second.digest())
	}
	const expected = "90af5361d572d2d46743a704f697624e16c1a37ee4cc6caf4b069995f7bdc2c5"
	if first.digest() != expected {
		t.Fatalf("PQ fixture digest = %s; want %s", first.digest(), expected)
	}
	t.Logf("pq_fixture_digest=%s", first.digest())
}

func TestPQSearchIsBoundedAuthorizedEligibleAndCancelable(t *testing.T) {
	source := buildFixtureGraph(t, 512, 24)
	graph, err := buildPQ(context.Background(), source, pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	query := append([]float32(nil), source.vector(37)...)
	result, err := graph.search(query, pqSearchOptions{Limit: 512, CandidateLimit: 512, NProbe: int(graph.coarse.Lists), MaximumCandidates: 10_000})
	if err != nil {
		t.Fatal(err)
	}
	if result.Truncated || len(result.Candidates) != 512 || result.Examined != 512 || result.UniqueNodes != result.Examined {
		t.Fatalf("PQ search result = %+v", result)
	}
	denied := result.Candidates[0].ID
	authorized, err := graph.search(query, pqSearchOptions{
		Limit: 512, CandidateLimit: 512, NProbe: int(graph.coarse.Lists), MaximumCandidates: 10_000,
		Authorize: func(id string) bool { return id != denied },
	})
	if err != nil {
		t.Fatal(err)
	}
	if authorized.Examined != 511 || len(authorized.Candidates) != 511 {
		t.Fatalf("authorized PQ result = %+v", authorized)
	}
	for _, item := range authorized.Candidates {
		if item.ID == denied {
			t.Fatal("denied identity was scored or returned")
		}
	}
	eligibleID := authorized.Candidates[len(authorized.Candidates)/2].ID
	eligible, err := graph.search(query, pqSearchOptions{
		Limit: 5, CandidateLimit: 512, NProbe: int(graph.coarse.Lists), MaximumCandidates: 10_000,
		Eligible: func(id string) bool { return id == eligibleID },
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(eligible.Candidates) != 1 || eligible.Candidates[0].ID != eligibleID {
		t.Fatalf("eligible PQ candidates = %+v", eligible.Candidates)
	}
	truncated, err := graph.search(query, pqSearchOptions{Limit: 10, CandidateLimit: 20, NProbe: int(graph.coarse.Lists), MaximumCandidates: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !truncated.Truncated || truncated.Examined != 1 {
		t.Fatalf("truncated PQ result = %+v", truncated)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := graph.searchContext(ctx, query, pqSearchOptions{Limit: 10, CandidateLimit: 20, NProbe: 4}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PQ search error = %v", err)
	}
}

func TestPQBuildHonorsCancellation(t *testing.T) {
	source := buildFixtureGraph(t, 512, 24)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := buildPQ(ctx, source, pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}, pqBuildOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled PQ build error = %v", err)
	}
}
