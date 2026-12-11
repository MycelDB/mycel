package ivf

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestPQFormatRoundTripIsDeterministicAndSearchEquivalent(t *testing.T) {
	source := buildFixtureGraph(t, 512, 24)
	graph, err := buildPQ(context.Background(), source, pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	binding := sha256.Sum256([]byte("ivf-pq-format-fixture-binding"))
	firstPath := filepath.Join(t.TempDir(), "first.ivfpq")
	secondPath := filepath.Join(t.TempDir(), "second.ivfpq")
	if err := writePQFile(context.Background(), firstPath, graph, binding); err != nil {
		t.Fatal(err)
	}
	if err := writePQFile(context.Background(), secondPath, graph, binding); err != nil {
		t.Fatal(err)
	}
	firstBytes, err := os.ReadFile(firstPath)
	if err != nil {
		t.Fatal(err)
	}
	secondBytes, err := os.ReadFile(secondPath)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(firstBytes, secondBytes) {
		t.Fatal("deterministic IVF-PQ writes differ")
	}
	info, err := os.Stat(firstPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("artifact permissions = %o; want 600", info.Mode().Perm())
	}
	opened, err := openPQFile(firstPath, binding)
	if err != nil {
		t.Fatal(err)
	}
	if opened.digest() != graph.digest() {
		t.Fatalf("opened digest = %s; want %s", opened.digest(), graph.digest())
	}
	query := source.vector(37)
	options := pqSearchOptions{Limit: 50, CandidateLimit: 100, NProbe: 12, MaximumCandidates: 10_000}
	before, err := graph.search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	after, err := opened.search(query, options)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("round-trip search differs: before=%+v after=%+v", before, after)
	}
}

func TestPQFormatRejectsMissingBindingCorruptionAndIncompatibility(t *testing.T) {
	source := buildFixtureGraph(t, 512, 24)
	graph, err := buildPQ(context.Background(), source, pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	binding := sha256.Sum256([]byte("expected-binding"))
	directory := t.TempDir()
	path := filepath.Join(directory, "graph.ivfpq")
	if err := writePQFile(context.Background(), path, graph, binding); err != nil {
		t.Fatal(err)
	}
	if _, err := openPQFile(filepath.Join(directory, "missing.ivfpq"), binding); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing artifact error = %v", err)
	}
	wrongBinding := sha256.Sum256([]byte("wrong-binding"))
	if _, err := openPQFile(path, wrongBinding); !errors.Is(err, errPQBindingMismatch) {
		t.Fatalf("binding error = %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	corrupted := append([]byte(nil), raw...)
	corrupted[int(pqFormatHeaderBytes)+3] ^= 0xff
	assertPQOpenError(t, directory, "checksum.ivfpq", corrupted, binding, errPQFormatCorrupt)
	assertPQOpenError(t, directory, "truncated.ivfpq", raw[:len(raw)-1], binding, errPQFormatCorrupt)
	assertPQOpenError(t, directory, "trailing.ivfpq", append(append([]byte(nil), raw...), 0), binding, errPQFormatCorrupt)

	incompatible := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(incompatible[8:12], pqFormatVersion+1)
	resignPQArtifact(incompatible)
	assertPQOpenError(t, directory, "version.ivfpq", incompatible, binding, errPQFormatIncompatible)

	badOffsets := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint32(badOffsets[int(pqFormatHeaderBytes)+4:int(pqFormatHeaderBytes)+8], math.MaxUint32)
	resignPQArtifact(badOffsets)
	assertPQOpenError(t, directory, "offsets.ivfpq", badOffsets, binding, errPQFormatCorrupt)

	duplicateID := append([]byte(nil), raw...)
	idsStart := int(pqFormatHeaderBytes) + len(graph.offsets)*4
	copy(duplicateID[idsStart+16:idsStart+32], duplicateID[idsStart:idsStart+16])
	resignPQArtifact(duplicateID)
	assertPQOpenError(t, directory, "duplicate.ivfpq", duplicateID, binding, errPQFormatCorrupt)

	nonFinite := append([]byte(nil), raw...)
	codebooksStart := idsStart + len(graph.ids)*16 + len(graph.centroids)*4
	binary.LittleEndian.PutUint32(nonFinite[codebooksStart:codebooksStart+4], math.Float32bits(float32(math.NaN())))
	resignPQArtifact(nonFinite)
	assertPQOpenError(t, directory, "nan.ivfpq", nonFinite, binding, errPQFormatCorrupt)
}

func TestPQFormatWriteHonorsCancellationAndLeavesNoPartialArtifact(t *testing.T) {
	graph, err := buildPQ(context.Background(), buildFixtureGraph(t, 512, 24), pqConfiguration{Subquantizers: 8, TrainingSamples: 256, TrainingIterations: 3}, pqBuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	path := filepath.Join(t.TempDir(), "canceled.ivfpq")
	if err := writePQFile(ctx, path, graph, [32]byte{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled write error = %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled artifact stat error = %v", err)
	}
}

func assertPQOpenError(t *testing.T, directory, name string, raw []byte, binding [32]byte, target error) {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openPQFile(path, binding); !errors.Is(err, target) {
		t.Fatalf("open %s error = %v; want %v", name, err, target)
	}
}

func resignPQArtifact(raw []byte) {
	checksum := sha256.Sum256(raw[:len(raw)-pqFormatTrailerBytes])
	copy(raw[len(raw)-pqFormatTrailerBytes:], checksum[:])
}
