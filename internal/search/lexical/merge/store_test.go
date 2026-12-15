package merge

import (
	"context"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/encryption"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalstatistics "github.com/myceldb/mycel/internal/search/lexical/statistics"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

func TestManifestPublicationPinningRecoveryAndReclamation(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	firstRef, firstStats := publishManifestSegment(t, root, 1, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")})
	first, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000301", Segments: []SegmentReference{firstRef}, Statistics: firstStats}, "")
	if err != nil {
		t.Fatal(err)
	}
	pin, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	secondRef, secondStats := publishManifestSegment(t, root, 2, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000082", 9, "memory")})
	second, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000302", Segments: []SegmentReference{secondRef}, Statistics: secondStats}, first.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000303", Segments: []SegmentReference{secondRef}, Statistics: secondStats}, first.Digest); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale predecessor error = %v", err)
	}
	if err := store.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, firstRef.FileName)); err != nil {
		t.Fatalf("pinned predecessor was reclaimed: %v", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, firstRef.FileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released predecessor remains: %v", err)
	}
	recovered, err := OpenStore(ctx, root, store.indexVersionID, binding)
	if err != nil {
		t.Fatal(err)
	}
	current, ok := recovered.Current()
	if !ok || current.Digest != second.Digest {
		t.Fatalf("recovered current = %+v/%t", current, ok)
	}
}

func TestConcurrentPinPublicationAndReclamationPreserveHeldGeneration(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	first, firstStats := publishManifestSegment(t, root, 11, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")})
	initial, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000421", Segments: []SegmentReference{first}, Statistics: firstStats}, "")
	if err != nil {
		t.Fatal(err)
	}
	held, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	for index := 0; index < 16; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			pin, err := store.Pin(ctx)
			if err == nil {
				_ = pin.Close()
			}
		}()
	}
	second, secondStats := publishManifestSegment(t, root, 12, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000082", 9, "memory")})
	if _, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000422", Segments: []SegmentReference{second}, Statistics: secondStats}, initial.Digest); err != nil {
		t.Fatal(err)
	}
	wait.Wait()
	if err := store.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, first.FileName)); err != nil {
		t.Fatalf("held generation was reclaimed: %v", err)
	}
	_ = held.Close()
	if err := store.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, first.FileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released generation remains: %v", err)
	}
}

func TestOpenStoreCanAdvanceBindingWithoutDroppingPinnedHistory(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	binding.SourceRevision = 8
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	first, statistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: "00000000-0000-4000-8000-000000000421", IndexVersionID: store.indexVersionID, Binding: binding, Documents: []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")}})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000422", Segments: []SegmentReference{first}, Statistics: statistics}, "")
	if err != nil {
		t.Fatal(err)
	}
	pinned, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	advanced := binding
	advanced.SourceRevision = 9
	if err := store.AdvanceBinding(advanced); err != nil {
		t.Fatal(err)
	}
	second, secondStatistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: "00000000-0000-4000-8000-000000000423", IndexVersionID: store.indexVersionID, Binding: advanced, Documents: []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000082", 9, "memory")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000424", Segments: []SegmentReference{second}, Statistics: secondStatistics}, initial.Digest); err != nil {
		t.Fatal(err)
	}
	if err := store.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, first.FileName)); err != nil {
		t.Fatalf("pinned segment was reclaimed: %v", err)
	}
	if err := pinned.Close(); err != nil {
		t.Fatal(err)
	}
	if err := store.Reclaim(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, first.FileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released segment stat error=%v, want not exist", err)
	}
}

func TestGenerationCanAdvanceSourceFenceWhileReusingOlderSegments(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	binding.SourceRevision = 8
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	first, firstStatistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: "00000000-0000-4000-8000-000000000411", IndexVersionID: store.indexVersionID, Binding: binding, Documents: []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")}})
	if err != nil {
		t.Fatal(err)
	}
	initial, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000412", Segments: []SegmentReference{first}, Statistics: firstStatistics}, "")
	if err != nil {
		t.Fatal(err)
	}
	advancedBinding := binding
	advancedBinding.SourceRevision = 9
	advanced, err := OpenStore(ctx, root, store.indexVersionID, advancedBinding)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := advanced.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: "00000000-0000-4000-8000-000000000413", IndexVersionID: advanced.indexVersionID, Binding: advancedBinding, Documents: []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000082", 9, "memory")}})
	if err != nil {
		t.Fatal(err)
	}
	statistics := aggregateSegmentStatistics(t, advanced, []SegmentReference{first, second}, advancedBinding)
	next, err := advanced.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000414", Segments: []SegmentReference{first, second}, Statistics: statistics}, initial.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if next.SourceRevision != 9 || len(next.Segments) != 2 {
		t.Fatalf("advanced manifest = %+v", next)
	}
	if _, err := OpenStore(ctx, root, store.indexVersionID, binding); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("older source fence reopened newer generation: %v", err)
	}
}

func TestRecoveryDiscardsUnpublishedManifestAndTemporaryFiles(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	segment, statistics := publishManifestSegment(t, root, 4, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")})
	store.fault = func(stage string) error {
		if stage == "manifest-renamed" {
			return errors.New("injected crash")
		}
		return nil
	}
	_, err = store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000304", Segments: []SegmentReference{segment}, Statistics: statistics}, "")
	if err == nil {
		t.Fatal("injected publication failure succeeded")
	}
	store.fault = nil
	if _, ok := store.Current(); ok {
		t.Fatal("unpublished manifest became current")
	}
	if err := os.WriteFile(filepath.Join(store.manifestDir, ".orphan.tmp-test"), []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenStore(ctx, root, store.indexVersionID, binding)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := recovered.Current(); ok {
		t.Fatal("recovery selected an unpublished manifest")
	}
	if _, err := os.Stat(filepath.Join(store.indexDirectory, segment.FileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unpublished segment remains: %v", err)
	}
}

func TestRecoveryAtEveryManifestPublicationBoundary(t *testing.T) {
	for ordinal, test := range []struct {
		stage     string
		committed bool
	}{{"manifest-fsynced", false}, {"manifest-renamed", false}, {"pointer-fsynced", false}, {"pointer-renamed", true}} {
		t.Run(test.stage, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			binding := mergeBinding()
			store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
			if err != nil {
				t.Fatal(err)
			}
			segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte(test.stage)).String()
			segment, statistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: store.indexVersionID, Binding: binding, Documents: []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")}})
			if err != nil {
				t.Fatal(err)
			}
			store.fault = func(stage string) error {
				if stage == test.stage {
					return errors.New("injected crash")
				}
				return nil
			}
			generationID := uuid.NewSHA1(uuid.NameSpaceOID, []byte{byte(ordinal), 0xee}).String()
			if _, err := store.Publish(ctx, Manifest{GenerationID: generationID, Segments: []SegmentReference{segment}, Statistics: statistics}, ""); err == nil {
				t.Fatal("injected publication failure succeeded")
			}
			recovered, err := OpenStore(ctx, root, store.indexVersionID, binding)
			if err != nil {
				t.Fatal(err)
			}
			manifest, ok := recovered.Current()
			if ok != test.committed || ok && manifest.GenerationID != generationID {
				t.Fatalf("recovered manifest = %+v/%t, committed=%t", manifest, ok, test.committed)
			}
		})
	}
}

func TestPointerRenameIsTheGenerationCommitPoint(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	segment, statistics := publishManifestSegment(t, root, 5, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")})
	store.fault = func(stage string) error {
		if stage == "pointer-renamed" {
			return errors.New("lost acknowledgement")
		}
		return nil
	}
	manifest, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000305", Segments: []SegmentReference{segment}, Statistics: statistics}, "")
	if err == nil || manifest.Digest != "" {
		// Publish returns the zero manifest on the injected lost acknowledgement.
		if err == nil {
			t.Fatal("lost acknowledgement was not injected")
		}
	}
	store.fault = nil
	recovered, err := OpenStore(ctx, root, store.indexVersionID, binding)
	if err != nil {
		t.Fatal(err)
	}
	current, ok := recovered.Current()
	if !ok || current.GenerationID != "00000000-0000-4000-8000-000000000305" {
		t.Fatalf("committed pointer was not recovered: %+v/%t", current, ok)
	}
}

func TestRecoveryRejectsSymlinkedCurrentPointer(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	store, err := OpenStore(ctx, root, "00000000-0000-4000-8000-000000000050", binding)
	if err != nil {
		t.Fatal(err)
	}
	segment, statistics := publishManifestSegment(t, root, 6, binding, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")})
	if _, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000306", Segments: []SegmentReference{segment}, Statistics: statistics}, ""); err != nil {
		t.Fatal(err)
	}
	currentPath := filepath.Join(store.indexDirectory, "CURRENT")
	payload, err := os.ReadFile(currentPath)
	if err != nil {
		t.Fatal(err)
	}
	external := filepath.Join(root, "external-current")
	if err := os.WriteFile(external, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(currentPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(external, currentPath); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenStore(ctx, root, store.indexVersionID, binding); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("symlinked current pointer error = %v", err)
	}
}

func TestEncryptedSegmentEnvelopeIsRequiredAndRecoverable(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	binding := mergeBinding()
	service, err := encryption.NewService(ctx, encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: base64.StdEncoding.EncodeToString(make([]byte, 32))})
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenStoreWithOptions(ctx, root, "00000000-0000-4000-8000-000000000050", binding, StoreOptions{Encryption: service})
	if err != nil {
		t.Fatal(err)
	}
	segmentID := "00000000-0000-4000-8000-000000000401"
	segment, statistics, err := store.PublishSegment(ctx, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: store.indexVersionID, Binding: binding, Documents: []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "graph")}})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(filepath.Join(store.indexDirectory, segment.FileName))
	if err != nil {
		t.Fatal(err)
	}
	if !segment.Encrypted || !encryption.IsEnvelope(payload) || segment.SHA256 == segment.PlaintextSHA256 {
		t.Fatalf("encrypted reference = %+v", segment)
	}
	manifest, err := store.Publish(ctx, Manifest{GenerationID: "00000000-0000-4000-8000-000000000402", Segments: []SegmentReference{segment}, Statistics: statistics}, "")
	if err != nil {
		t.Fatal(err)
	}
	pin, err := store.Pin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pin.Readers) != 1 {
		t.Fatalf("reader count = %d", len(pin.Readers))
	}
	_ = pin.Close()
	if _, err := OpenStore(ctx, root, store.indexVersionID, binding); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("encrypted recovery without keys = %v", err)
	}
	recovered, err := OpenStoreWithOptions(ctx, root, store.indexVersionID, binding, StoreOptions{Encryption: service})
	if err != nil {
		t.Fatal(err)
	}
	current, ok := recovered.Current()
	if !ok || current.Digest != manifest.Digest {
		t.Fatalf("recovered manifest = %+v/%t", current, ok)
	}
}

func aggregateSegmentStatistics(t *testing.T, store *Store, segments []SegmentReference, binding lexicaltarget.Binding) lexicaltarget.Statistics {
	t.Helper()
	accumulator, err := lexicalstatistics.New(binding)
	if err != nil {
		t.Fatal(err)
	}
	for _, segment := range segments {
		reader, err := store.openSegmentAt(context.Background(), segment, binding)
		if err != nil {
			t.Fatal(err)
		}
		snapshot, err := reader.Snapshot()
		_ = reader.Close()
		if err != nil {
			t.Fatal(err)
		}
		contributions, err := lexicalstatistics.Contributions(snapshot)
		if err != nil {
			t.Fatal(err)
		}
		for _, contribution := range contributions {
			contribution.Binding = binding
			if err := accumulator.Apply(contribution); err != nil {
				t.Fatal(err)
			}
		}
	}
	return accumulator.Snapshot()
}

func publishManifestSegment(t *testing.T, root string, ordinal int, binding lexicaltarget.Binding, documents []lexicaldocument.Document) (SegmentReference, lexicaltarget.Statistics) {
	t.Helper()
	segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte{byte(ordinal), 0xff}).String()
	published, err := lexicaltarget.Publish(context.Background(), root, lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: "00000000-0000-4000-8000-000000000050", Binding: binding, Documents: documents})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lexicaltarget.Open(context.Background(), published.Path, lexicaltarget.OpenOptions{ExpectedSHA256: published.Metadata.SHA256, ExpectedBinding: &binding})
	if err != nil {
		t.Fatal(err)
	}
	statistics, err := reader.Statistics()
	if err != nil {
		t.Fatal(err)
	}
	_ = reader.Close()
	return SegmentReference{SegmentID: segmentID, FileName: filepath.Base(published.Path), SHA256: published.Metadata.SHA256, PlaintextSHA256: published.Metadata.SHA256, Bytes: published.Metadata.Bytes}, statistics
}
