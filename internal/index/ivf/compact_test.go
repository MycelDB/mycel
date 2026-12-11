package ivf

import (
	"context"
	"errors"
	"testing"
)

func TestCompactPQBuilderMatchesTwoStageBuilder(t *testing.T) {
	const count, dimensions = 512, 24
	ids := fixtureIDs(count)
	vectors := make([][]float32, count)
	for index := range vectors {
		vectors[index] = fixtureVector(index, dimensions)
	}
	coarse := fixtureConfiguration(dimensions)
	pq := pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}
	compact, err := buildCompactPQ(context.Background(), ids, vectors, coarse, pq, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	twoStage, err := buildPQ(context.Background(), buildFixtureGraph(t, count, dimensions), pq, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if compact.digest() != twoStage.digest() {
		t.Fatalf("compact digest = %s; two-stage digest = %s", compact.digest(), twoStage.digest())
	}
}

func TestCompactSphericalPQBuilderIsDeterministicAndSearchable(t *testing.T) {
	const count, dimensions = 512, 24
	ids := fixtureIDs(count)
	vectors := make([][]float32, count)
	for index := range vectors {
		vectors[index] = fixtureVector(index, dimensions)
	}
	coarse := fixtureConfiguration(dimensions)
	pq := pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}
	first, err := buildCompactPQSpherical(context.Background(), ids, vectors, coarse, pq, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := buildCompactPQSpherical(context.Background(), ids, vectors, coarse, pq, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if first.routingMode != pqRoutingSphericalIP || first.navigationDimensions != dimensions || first.digest() != second.digest() {
		t.Fatalf("spherical compact graph mismatch: mode=%s nav=%d first=%s second=%s", first.routingMode, first.navigationDimensions, first.digest(), second.digest())
	}
	result, err := first.search(vectors[0], pqSearchOptions{Limit: 10, CandidateLimit: 32, NProbe: 8, MaximumCandidates: 10_000})
	if err != nil || len(result.Candidates) != 10 || result.Truncated {
		t.Fatalf("spherical search result=%+v error=%v", result, err)
	}
}

func TestCompactPQMillionVectorAdmissionIsBounded(t *testing.T) {
	coarse := defaultConfiguration(768, "INNER_PRODUCT")
	pq := pqConfiguration{Subquantizers: 96, TrainingSamples: 4096, TrainingIterations: 4}
	reserved, err := estimateCompactPQBuildReservedBytes(1_000_000, coarse, pq)
	if err != nil {
		t.Fatal(err)
	}
	if reserved > maximumFeasibilityBytes {
		t.Fatalf("compact million-vector reservation = %d; want <= %d", reserved, maximumFeasibilityBytes)
	}
}

func TestCompactPQBuilderHonorsCancellationAndSortedIdentity(t *testing.T) {
	ids := fixtureIDs(256)
	vectors := make([][]float32, len(ids))
	for index := range vectors {
		vectors[index] = fixtureVector(index, 24)
	}
	coarse := fixtureConfiguration(24)
	pq := pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := buildCompactPQ(ctx, ids, vectors, coarse, pq, pqBuildOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled compact build error = %v", err)
	}
	ids[0], ids[1] = ids[1], ids[0]
	if _, err := buildCompactPQ(context.Background(), ids, vectors, coarse, pq, pqBuildOptions{}); err == nil {
		t.Fatal("unsorted compact identities were accepted")
	}
}
