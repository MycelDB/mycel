package serving

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	"github.com/myceldb/mycel/internal/encryption"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	servingIndex      = "00000000-0000-4000-8000-000000000050"
	servingDomain     = "00000000-0000-4000-8000-000000000010"
	servingPopulation = "00000000-0000-4000-8000-000000000110"
	servingPopVersion = "00000000-0000-4000-8000-000000000111"
	servingProjection = "00000000-0000-4000-8000-000000000060"
	servingField      = "00000000-0000-4000-8000-000000000070"
	servingSource     = "00000000-0000-4000-8000-000000000071"
	servingIndexAV    = "00000000-0000-4000-8000-000000000072"
	servingSearchAV   = "00000000-0000-4000-8000-000000000073"
)

func TestOwnerPublishesOneCoherentStateAndFencesInvalidReplacement(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	baseDocument := servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")
	_, generation, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{baseDocument}, "")
	delta := servingSnapshot(t, servingBinding(2), "delta-two", servingDocument("00000000-0000-4000-8000-000000000002", 2, "beta"))
	owner, err := NewOwner(servingIndex, servingBinding(1), Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	var graphReleases atomic.Int32
	info, err := owner.Publish(ctx, Publication{
		Generation:                        generation,
		SearchableDelta:                   []lexicaltarget.Snapshot{delta},
		OrdinarySuppressions:              lexicalmerge.DeletionOverlay{baseDocument.ID: 3},
		VisibleSuppressionCompleteThrough: 3,
		AnalyzerBindings:                  servingAnalyzers(),
		Watermarks:                        Watermarks{BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 3},
		GraphVersion:                      servingGraphVersion(3, &graphReleases),
	})
	if err != nil {
		t.Fatal(err)
	}
	if info.Revisions.BaseIndexed != 1 || info.Revisions.Searchable != 2 || info.Revisions.Visible != 3 || info.Statistics.LiveDocuments != 1 || info.StateDigest == "" {
		t.Fatalf("published info = %+v", info)
	}
	pinned, err := owner.Pin(0)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := pinned.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if results := servingSearch(t, snapshot, "beta"); len(results.Results) != 1 || results.Results[0].DocumentID != "00000000-0000-4000-8000-000000000002" {
		t.Fatalf("beta results = %+v", results.Results)
	}
	if results := servingSearch(t, snapshot, "alpha"); len(results.Results) != 0 {
		t.Fatalf("suppressed alpha results = %+v", results.Results)
	}
	if err := pinned.Close(); err != nil {
		t.Fatal(err)
	}

	store, err := lexicalmerge.OpenStore(ctx, root, servingIndex, servingBinding(1))
	if err != nil {
		t.Fatal(err)
	}
	redundant, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	badDelta := delta
	badDelta.Statistics.Binding.SecurityPopulationVersionID = "00000000-0000-4000-8000-000000000999"
	_, err = owner.Publish(ctx, Publication{
		Generation:       redundant,
		SearchableDelta:  []lexicaltarget.Snapshot{badDelta},
		AnalyzerBindings: servingAnalyzers(),
		Watermarks:       Watermarks{BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 4},
		GraphVersion:     servingGraphVersion(4, nil),
	})
	if !errors.Is(err, ErrIncompatible) {
		t.Fatalf("invalid replacement error = %v", err)
	}
	_ = redundant.Close()
	current, err := owner.Pin(0)
	if err != nil || current.StateDigest != info.StateDigest {
		t.Fatalf("current after fenced publication = %+v err=%v", current, err)
	}
	_ = current.Close()
	if graphReleases.Load() != 0 {
		t.Fatalf("current graph pin released early: %d", graphReleases.Load())
	}
}

func TestSameVisibleRevisionRejectsSearchableRegression(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	base := servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")
	store, generation, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{base}, "")
	owner, _ := NewOwner(servingIndex, servingBinding(1), Options{})
	defer owner.Close()
	delta := servingSnapshot(t, servingBinding(2), "searchable-two", servingDocument("00000000-0000-4000-8000-000000000002", 2, "beta"))
	publication := Publication{
		Generation:                        generation,
		SearchableDelta:                   []lexicaltarget.Snapshot{delta},
		OrdinarySuppressions:              lexicalmerge.DeletionOverlay{base.ID: 3},
		VisibleSuppressionCompleteThrough: 3,
		AnalyzerBindings:                  servingAnalyzers(),
		Watermarks:                        Watermarks{BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 3},
		GraphVersion:                      servingGraphVersion(3, nil),
	}
	if _, err := owner.Publish(ctx, publication); err != nil {
		t.Fatal(err)
	}
	regressed, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = owner.Publish(ctx, Publication{
		Generation:                        regressed,
		OrdinarySuppressions:              lexicalmerge.DeletionOverlay{base.ID: 3},
		VisibleSuppressionCompleteThrough: 3,
		AnalyzerBindings:                  servingAnalyzers(),
		Watermarks:                        Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 3},
		GraphVersion:                      servingGraphVersion(3, nil),
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("searchable regression error = %v", err)
	}
	_ = regressed.Close()
	current, err := owner.Pin(3)
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if current.Revisions.Searchable != 2 {
		t.Fatalf("current searchable revision = %d", current.Revisions.Searchable)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := owner.WaitUntilSearchable(cancelled, 3); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled wait error = %v", err)
	}
}

func TestFlushMergeReplacementPreservesOldPinnedReadersScoresAndOrdering(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	alpha := servingDocument("00000000-0000-4000-8000-000000000001", 1, "common", "alpha")
	beta := servingDocument("00000000-0000-4000-8000-000000000002", 2, "common", "beta")
	_, firstGeneration, firstManifest := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{alpha}, "")
	owner, _ := NewOwner(servingIndex, servingBinding(1), Options{})
	var firstGraphReleases atomic.Int32
	if _, err := owner.Publish(ctx, Publication{
		Generation:       firstGeneration,
		SearchableDelta:  []lexicaltarget.Snapshot{servingSnapshot(t, servingBinding(2), "delta-flush", beta)},
		AnalyzerBindings: servingAnalyzers(),
		Watermarks:       Watermarks{BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 2},
		GraphVersion:     servingGraphVersion(2, &firstGraphReleases),
	}); err != nil {
		t.Fatal(err)
	}
	oldReader, err := owner.Pin(2)
	if err != nil {
		t.Fatal(err)
	}
	oldSnapshot, _ := oldReader.Snapshot()
	before := servingSearch(t, oldSnapshot, "common")

	_, secondGeneration, _ := servingGeneration(t, root, servingBinding(2), []lexicaldocument.Document{alpha, beta}, firstManifest.Digest)
	var secondGraphReleases atomic.Int32
	if _, err := owner.Publish(ctx, Publication{
		Generation:       secondGeneration,
		AnalyzerBindings: servingAnalyzers(),
		Watermarks:       Watermarks{BaseIndexed: 2, Durable: 2, Searchable: 2, Visible: 2},
		GraphVersion:     servingGraphVersion(2, &secondGraphReleases),
	}); err != nil {
		t.Fatal(err)
	}
	if firstGraphReleases.Load() != 0 {
		t.Fatal("flush invalidated an old pinned reader")
	}
	current, err := owner.Pin(2)
	if err != nil {
		t.Fatal(err)
	}
	currentSnapshot, _ := current.Snapshot()
	after := servingSearch(t, currentSnapshot, "common")
	stillPinned := servingSearch(t, oldSnapshot, "common")
	if !reflect.DeepEqual(before, after) || !reflect.DeepEqual(before, stillPinned) {
		t.Fatalf("flush changed exact results\nbefore=%+v\nafter=%+v\nold=%+v", before, after, stillPinned)
	}
	_ = current.Close()
	_ = oldReader.Close()
	if firstGraphReleases.Load() != 1 {
		t.Fatalf("retired graph pin releases = %d", firstGraphReleases.Load())
	}
	if err := owner.Close(); err != nil {
		t.Fatal(err)
	}
	if secondGraphReleases.Load() != 1 {
		t.Fatalf("current graph pin releases = %d", secondGraphReleases.Load())
	}
}

func TestRetentionExpiresNewPinsButPreservesAlreadyPinnedState(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	now := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	_, initial, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")}, "")
	owner, err := NewOwner(servingIndex, servingBinding(1), Options{HistoricalWindow: time.Hour, MaximumStates: 2, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	var releases [3]atomic.Int32
	if _, err := owner.Publish(ctx, Publication{Generation: initial, AnalyzerBindings: servingAnalyzers(), Watermarks: Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1}, GraphVersion: servingGraphVersion(1, &releases[0])}); err != nil {
		t.Fatal(err)
	}
	held, err := owner.Pin(1)
	if err != nil {
		t.Fatal(err)
	}
	store, err := lexicalmerge.OpenStore(ctx, root, servingIndex, servingBinding(1))
	if err != nil {
		t.Fatal(err)
	}
	for revision := uint64(2); revision <= 3; revision++ {
		generation, err := store.Pin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		delta := servingSnapshot(t, servingBinding(revision), fmt.Sprintf("retention-%d", revision), servingDocument(uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprint(revision))).String(), revision, fmt.Sprintf("term%d", revision)))
		if _, err := owner.Publish(ctx, Publication{Generation: generation, SearchableDelta: []lexicaltarget.Snapshot{delta}, AnalyzerBindings: servingAnalyzers(), Watermarks: Watermarks{BaseIndexed: 1, Durable: revision, Searchable: revision, Visible: revision}, GraphVersion: servingGraphVersion(revision, &releases[revision-1])}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := owner.Pin(1); !errors.Is(err, ErrExpired) {
		t.Fatalf("pruned historical pin error = %v", err)
	}
	if releases[0].Load() != 0 {
		t.Fatal("already-pinned expired state was released")
	}
	if _, err := held.Snapshot(); err != nil {
		t.Fatalf("held historical state became unusable: %v", err)
	}
	_ = held.Close()
	if releases[0].Load() != 1 {
		t.Fatalf("expired state releases = %d", releases[0].Load())
	}
	now = now.Add(2 * time.Hour)
	if err := owner.Prune(); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.Pin(2); !errors.Is(err, ErrExpired) {
		t.Fatalf("age-pruned revision error = %v", err)
	}
	status, err := owner.Status()
	if err != nil || status.HistoricalFrom != 3 || len(status.Retained) != 1 {
		t.Fatalf("retention status = %+v err=%v", status, err)
	}
	_ = owner.Close()
}

func TestConcurrentPinPublicationAndPruneKeepCompleteStates(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, generation, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")}, "")
	owner, _ := NewOwner(servingIndex, servingBinding(1), Options{MaximumStates: 4})
	if _, err := owner.Publish(ctx, Publication{Generation: generation, AnalyzerBindings: servingAnalyzers(), Watermarks: Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1}, GraphVersion: servingGraphVersion(1, nil)}); err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	errorsFound := make(chan error, 128)
	for worker := 0; worker < 8; worker++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			for attempt := 0; attempt < 50; attempt++ {
				pinned, err := owner.Pin(0)
				if err != nil {
					errorsFound <- err
					return
				}
				snapshot, err := pinned.Snapshot()
				if err == nil && (len(snapshot.Documents) != 1 || snapshot.Statistics.LiveDocuments != 1) {
					err = ErrIncompatible
				}
				_ = pinned.Close()
				if err != nil {
					errorsFound <- err
					return
				}
			}
		}()
	}
	wait.Add(1)
	go func() {
		defer wait.Done()
		for revision := uint64(2); revision <= 20; revision++ {
			pin, err := store.Pin(ctx)
			if err != nil {
				errorsFound <- err
				return
			}
			_, err = owner.Publish(ctx, Publication{Generation: pin, AnalyzerBindings: servingAnalyzers(), Watermarks: Watermarks{BaseIndexed: 1, Durable: revision, Searchable: revision, Visible: revision}, GraphVersion: servingGraphVersion(revision, nil)})
			if err != nil {
				_ = pin.Close()
				errorsFound <- err
				return
			}
			if err := owner.Prune(); err != nil {
				errorsFound <- err
				return
			}
		}
	}()
	wait.Wait()
	close(errorsFound)
	for err := range errorsFound {
		t.Fatalf("concurrent serving-state operation: %v", err)
	}
	status, err := owner.Status()
	if err != nil || status.Current.Revisions.Visible != 20 || len(status.Retained) > 4 {
		t.Fatalf("concurrent status = %+v err=%v", status, err)
	}
	_ = owner.Close()
}

func TestEncryptionRequiredFencesPlaintextGenerationAsACompleteState(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	_, generation, _ := servingGeneration(t, root, servingBinding(1), []lexicaldocument.Document{servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")}, "")
	owner, err := NewOwner(servingIndex, servingBinding(1), Options{RequireEncryption: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = owner.Publish(ctx, Publication{Generation: generation, AnalyzerBindings: servingAnalyzers(), Watermarks: Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1}, GraphVersion: servingGraphVersion(1, nil)})
	if !errors.Is(err, ErrIncompatible) {
		t.Fatalf("plaintext publication error = %v", err)
	}
	if _, err := owner.Pin(0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("partial state became visible: %v", err)
	}
	_ = generation.Close()
	_ = owner.Close()
}

func TestEncryptionRequiredAcceptsAuthenticatedEncryptedGeneration(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := servingBinding(1)
	service, err := encryption.NewService(ctx, encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: base64.StdEncoding.EncodeToString(make([]byte, 32))})
	if err != nil {
		t.Fatal(err)
	}
	store, err := lexicalmerge.OpenStoreWithOptions(ctx, root, servingIndex, binding, lexicalmerge.StoreOptions{Encryption: service})
	if err != nil {
		t.Fatal(err)
	}
	document := servingDocument("00000000-0000-4000-8000-000000000001", 1, "alpha")
	segment, statistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: "00000000-0000-4000-8000-000000000401", IndexVersionID: servingIndex, Binding: binding, Documents: []lexicaldocument.Document{document}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(ctx, lexicalmerge.Manifest{GenerationID: "00000000-0000-4000-8000-000000000402", Segments: []lexicalmerge.SegmentReference{segment}, Statistics: statistics}, ""); err != nil {
		t.Fatal(err)
	}
	generation, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	owner, _ := NewOwner(servingIndex, binding, Options{RequireEncryption: true})
	if _, err := owner.Publish(ctx, Publication{Generation: generation, AnalyzerBindings: servingAnalyzers(), Watermarks: Watermarks{BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1}, GraphVersion: servingGraphVersion(1, nil)}); err != nil {
		t.Fatal(err)
	}
	pinned, err := owner.Pin(0)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, _ := pinned.Snapshot()
	if results := servingSearch(t, snapshot, "alpha"); len(results.Results) != 1 {
		t.Fatalf("encrypted serving results = %+v", results.Results)
	}
	_ = pinned.Close()
	_ = owner.Close()
}

func servingGeneration(t *testing.T, root string, binding lexicaltarget.Binding, documents []lexicaldocument.Document, predecessor string) (*lexicalmerge.Store, *lexicalmerge.PinnedGeneration, lexicalmerge.Manifest) {
	t.Helper()
	ctx := context.Background()
	store, err := lexicalmerge.OpenStore(ctx, root, servingIndex, binding)
	if err != nil {
		t.Fatal(err)
	}
	segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("serving-segment-%d-%s", binding.SourceRevision, predecessor))).String()
	segment, statistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: servingIndex, Binding: binding, Documents: documents})
	if err != nil {
		t.Fatal(err)
	}
	generationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("serving-generation-%d-%s", binding.SourceRevision, predecessor))).String()
	manifest, err := store.Publish(ctx, lexicalmerge.Manifest{GenerationID: generationID, Segments: []lexicalmerge.SegmentReference{segment}, Statistics: statistics}, predecessor)
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return store, pinned, manifest
}

func servingSnapshot(t *testing.T, binding lexicaltarget.Binding, seed string, documents ...lexicaldocument.Document) lexicaltarget.Snapshot {
	t.Helper()
	snapshot, err := buildReplaySnapshot(context.Background(), servingIndex, binding, seed, documents)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func servingDocument(id string, revision uint64, terms ...string) lexicaldocument.Document {
	tokens := make([]lexicalanalyzer.PipelineToken, len(terms))
	for index, term := range terms {
		tokens[index] = lexicalanalyzer.PipelineToken{Term: term, Position: uint32(index), PositionIncrement: 1, StartByte: uint32(index * 8), EndByte: uint32(index*8 + len(term))}
	}
	return lexicaldocument.Document{
		ID: id, ProjectionID: servingProjection, OwnerKind: derivedmodel.EntityKindNode, OwnerID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("owner-"+id)).String(), DomainID: servingDomain, SourceRevision: revision,
		Fields: []lexicaldocument.Field{{LexicalFieldID: servingField, SourceFieldID: servingSource, IndexAnalyzerVersionID: servingIndexAV, SearchAnalyzerVersionID: servingSearchAV, IndexAnalyzerCompatibilityFingerprint: servingDigest("index-analyzer"), SearchAnalyzerCompatibilityFingerprint: servingDigest("search-analyzer"), EmitPositions: true, EmitOffsets: true, Length: uint32(len(tokens)), Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: revision, Tokens: tokens}}}},
	}
}

func servingBinding(revision uint64) lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: servingDigest("index"), DocumentPlanFingerprint: servingDigest("plan"), DomainID: servingDomain, SecurityPopulationID: servingPopulation, SecurityPopulationVersionID: servingPopVersion, MembershipPolicyFingerprint: servingDigest("population"), SourceRevision: revision}
}

func servingAnalyzers() []AnalyzerBinding {
	return []AnalyzerBinding{{LexicalFieldID: servingField, SourceFieldID: servingSource, IndexAnalyzerVersionID: servingIndexAV, SearchAnalyzerVersionID: servingSearchAV, IndexAnalyzerCompatibilityFingerprint: servingDigest("index-analyzer"), SearchAnalyzerCompatibilityFingerprint: servingDigest("search-analyzer"), EmitPositions: true, EmitOffsets: true}}
}

func servingGraphVersion(revision uint64, releases *atomic.Int32) GraphVersion {
	return GraphVersion{Revision: revision, Digest: servingDigest(fmt.Sprintf("graph-%d", revision)), Release: func() error {
		if releases != nil {
			releases.Add(1)
		}
		return nil
	}}
}

func servingSearch(t *testing.T, snapshot lexicaltarget.Snapshot, term string) lexicalranking.SearchResponse {
	t.Helper()
	corpus, err := lexicalranking.NewCorpus([]lexicaltarget.Snapshot{snapshot})
	if err != nil {
		t.Fatal(err)
	}
	eligible := make([]string, len(snapshot.Documents))
	for index, document := range snapshot.Documents {
		eligible[index] = document.DocumentID
	}
	response, err := corpus.Search(lexicalranking.SearchRequest{Expression: lexicalranking.Term(term), EligibleDocumentIDs: eligible})
	if err != nil {
		t.Fatal(err)
	}
	return response
}

func servingDigest(seed string) string {
	digest := sha256.Sum256([]byte(seed))
	return fmt.Sprintf("%x", digest[:])
}
