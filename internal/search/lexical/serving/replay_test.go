package serving

import (
	"context"
	"errors"
	"reflect"
	"testing"

	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
)

type servingReplaySource struct {
	snapshot CertifiedSnapshot
	changes  []Change
	complete uint64
}

func (s *servingReplaySource) CertifiedSnapshot(context.Context, string, uint64) (CertifiedSnapshot, error) {
	return s.snapshot, nil
}

func (s *servingReplaySource) ReplayCommitted(_ context.Context, _ string, _, _ uint64, apply func(Change) error) (ReplayResult, error) {
	for _, change := range s.changes {
		if err := apply(change); err != nil {
			return ReplayResult{}, err
		}
	}
	return ReplayResult{CompleteThrough: s.complete}, nil
}

func TestRebuildRestoresVolatileDeltaAndSuppressionsAfterRestart(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	alpha := servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")
	beta := servingDocument("00000000-0000-4000-8000-000000000002", 2, "beta")
	updatedAlpha := servingDocument(alpha.ID, 3, "gamma")
	store, generation, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{alpha}, "")
	source := &servingReplaySource{
		snapshot: CertifiedSnapshot{Revision: 1, Certified: true, Binding: servingBinding(1), Documents: []lexicaldocument.Document{alpha}, AnalyzerBindings: servingAnalyzers()},
		changes:  []Change{{Revision: 2, Document: &beta}, {Revision: 3, Document: &updatedAlpha}},
		complete: 3,
	}
	owner, _ := NewOwner(servingIndex, servingBinding(1), Options{})
	first, err := owner.Rebuild(ctx, RebuildRequest{Generation: generation, Source: source, Searchable: 2, Durable: 2, Visible: 3, AnalyzerBindings: servingAnalyzers(), GraphVersion: servingGraphVersion(3, nil)})
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := owner.Pin(0)
	if err != nil {
		t.Fatal(err)
	}
	firstSnapshot, _ := pinned.Snapshot()
	if results := servingSearch(t, firstSnapshot, "beta"); len(results.Results) != 1 || results.Results[0].DocumentID != beta.ID {
		t.Fatalf("rebuilt beta results = %+v", results.Results)
	}
	if results := servingSearch(t, firstSnapshot, "alpha"); len(results.Results) != 0 {
		t.Fatalf("obsolete alpha results = %+v", results.Results)
	}
	if results := servingSearch(t, firstSnapshot, "gamma"); len(results.Results) != 0 {
		t.Fatalf("pending gamma results = %+v", results.Results)
	}
	_ = pinned.Close()
	_ = owner.Close()

	// Simulate a cold owner restart: recover the immutable generation from disk,
	// pin it again, and reconstruct all volatile state from certified replay.
	recoveredStore, err := lexicalmerge.OpenStore(ctx, root, servingIndex, servingBinding(1))
	if err != nil {
		t.Fatal(err)
	}
	recoveredGeneration, err := recoveredStore.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	restarted, _ := NewOwner(servingIndex, servingBinding(1), Options{})
	second, err := restarted.Rebuild(ctx, RebuildRequest{Generation: recoveredGeneration, Source: source, Searchable: 2, Durable: 2, Visible: 3, AnalyzerBindings: servingAnalyzers(), GraphVersion: servingGraphVersion(3, nil)})
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := restarted.Pin(0)
	if err != nil {
		t.Fatal(err)
	}
	secondSnapshot, _ := reopened.Snapshot()
	if first.StateDigest != second.StateDigest || !reflect.DeepEqual(firstSnapshot, secondSnapshot) {
		t.Fatalf("restart reconstruction drifted\nfirst=%+v\nsecond=%+v", first, second)
	}
	_ = reopened.Close()
	_ = restarted.Close()
	_ = store.Reclaim()
}

func TestRebuildReplayGapAndCertifiedMismatchPublishNothing(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	alpha := servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")
	store, generation, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{alpha}, "")
	owner, _ := NewOwner(servingIndex, servingBinding(1), Options{})
	gap := &servingReplaySource{snapshot: CertifiedSnapshot{Revision: 1, Certified: true, Binding: servingBinding(1), Documents: []lexicaldocument.Document{alpha}, AnalyzerBindings: servingAnalyzers()}, complete: 2}
	_, err := owner.Rebuild(ctx, RebuildRequest{Generation: generation, Source: gap, Searchable: 2, Durable: 2, Visible: 3, AnalyzerBindings: servingAnalyzers(), GraphVersion: servingGraphVersion(3, nil)})
	if !errors.Is(err, ErrReplayGap) {
		t.Fatalf("replay gap error = %v", err)
	}
	if _, err := owner.Pin(0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("replay gap exposed partial state: %v", err)
	}
	_ = generation.Close()

	secondGeneration, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	mismatch := &servingReplaySource{snapshot: CertifiedSnapshot{Revision: 1, Certified: true, Binding: servingBinding(1), Documents: []lexicaldocument.Document{servingDocument(alpha.ID, 1, "different")}, AnalyzerBindings: servingAnalyzers()}, complete: 1}
	_, err = owner.Rebuild(ctx, RebuildRequest{Generation: secondGeneration, Source: mismatch, Searchable: 1, Durable: 1, Visible: 1, AnalyzerBindings: servingAnalyzers(), GraphVersion: servingGraphVersion(1, nil)})
	if !errors.Is(err, ErrIncompatible) {
		t.Fatalf("certified mismatch error = %v", err)
	}
	if _, err := owner.Pin(0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("certified mismatch exposed partial state: %v", err)
	}
	_ = secondGeneration.Close()
	_ = owner.Close()
}
