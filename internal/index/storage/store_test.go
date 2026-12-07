package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	indexhnsw "github.com/myceldb/mycel/internal/index/hnsw"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/projection"
)

func TestStorePublishesReplacesPinsAndRecoversGenerations(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	firstRequest := buildRequest(1, "")
	first, err := store.BeginBuild(ctx, firstRequest)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Validate(ctx, first.Manifest()); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	firstHandle, err := store.OpenActive(ctx, firstRequest.Header.IndexVersionID, firstRequest.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	if firstHandle.Manifest().Header.GenerationID != firstRequest.Header.GenerationID || firstHandle.Reader().Count() != 3 {
		t.Fatalf("first handle = %#v", firstHandle.Manifest())
	}
	secondRequest := buildRequest(2, firstRequest.Header.GenerationID)
	second, err := store.BeginBuild(ctx, secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	active, err := store.OpenActive(ctx, secondRequest.Header.IndexVersionID, secondRequest.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	if active.Manifest().Header.GenerationID != secondRequest.Header.GenerationID {
		t.Fatalf("active generation = %s", active.Manifest().Header.GenerationID)
	}
	_ = active.Close()
	activeManifests, err := store.ActiveManifests(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(activeManifests) != 1 || activeManifests[0].Header.GenerationID != secondRequest.Header.GenerationID {
		t.Fatalf("active manifests = %#v", activeManifests)
	}
	generations, err := store.Generations(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(generations) != 2 || generations[0].StorageBytes == 0 || generations[1].StorageBytes == 0 {
		t.Fatalf("generation inspection = %#v", generations)
	}
	if err := store.Retire(ctx, firstRequest.Header.GenerationID); !errors.Is(err, ErrPinned) {
		t.Fatalf("Retire(pinned) error = %v", err)
	}
	if err := firstHandle.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "generations", string(firstRequest.Header.GenerationID))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired generation still exists: %v", err)
	}
	restarted, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	recovered, err := restarted.OpenActive(ctx, secondRequest.Header.IndexVersionID, secondRequest.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	if recovered.Manifest().ManifestDigest != second.manifest.ManifestDigest {
		t.Fatalf("recovered manifest = %#v", recovered.Manifest())
	}
}

func TestStorePublishesAndReopensHNSWGeneration(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	request, query := hnswBuildRequest(t, 1, "")
	publication, err := store.BeginBuild(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if publication.Manifest().Format != indexhnsw.FormatName || publication.Manifest().MaterializerVersion != VectorMaterializerVersion {
		t.Fatalf("artifact manifest = %+v", publication.Manifest())
	}
	if _, err := publication.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	handle, err := store.OpenActive(ctx, request.Header.IndexVersionID, request.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	if handle.Reader() != nil || handle.HNSWReader() == nil {
		t.Fatal("HNSW generation opened with the wrong reader")
	}
	result, err := handle.HNSWReader().Search(query, indexhnsw.SearchOptions{Limit: 2, Effort: 4, MaximumCandidates: 64})
	if err != nil || len(result.Candidates) != 2 {
		t.Fatalf("Search() result=%+v error=%v", result, err)
	}
	if err := handle.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := restarted.OpenActive(ctx, request.Header.IndexVersionID, request.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	header := reopened.Manifest().Header
	if header.Version != indexhnsw.FormatVersion || header.Algorithm != indexmodel.AlgorithmHNSW || header.MaximumBaseConnections != header.MaximumConnections*2 || header.NavigationMode != indexhnsw.NavigationModeDirectMetric || header.NavigationNormalization != 0 || header.NeighborSelectionMode != indexhnsw.NeighborSelectionDiversified || header.CandidateExtension || header.SegmentCount != 1 || header.SegmentID != indexhnsw.StableSegmentID(header.GenerationID, 0, 1) || reopened.Manifest().IDsSHA256 == "" || reopened.Manifest().VectorsSHA256 == "" || reopened.Manifest().GraphSHA256 == "" {
		t.Fatalf("reopened HNSW manifest = %+v", reopened.Manifest())
	}
}

func TestStoreReopensPriorHNSWGenerationVersions(t *testing.T) {
	writers := []struct {
		name    string
		version uint32
		write   func(context.Context, string, indexhnsw.Header, *indexhnsw.Graph) (indexhnsw.Metadata, error)
	}{
		{name: "v1", version: indexhnsw.LegacyFormatVersion, write: indexhnsw.WriteLegacyFileV1},
		{name: "v2", version: indexhnsw.TopologyFormatVersion, write: indexhnsw.WriteLegacyFileV2},
	}
	for _, item := range writers {
		t.Run(item.name, func(t *testing.T) {
			ctx := context.Background()
			root := t.TempDir()
			store, err := Open(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			request, query := hnswBuildRequest(t, 1, "")
			publication, err := store.BeginBuild(ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := publication.Activate(ctx); err != nil {
				t.Fatal(err)
			}
			directory := filepath.Join(root, "generations", string(request.Header.GenerationID))
			artifactPath := filepath.Join(directory, hnswFileName)
			if err := os.Remove(artifactPath); err != nil {
				t.Fatal(err)
			}
			metadata, err := item.write(ctx, artifactPath, publication.manifest.Header.hnsw(), request.HNSWGraph)
			if err != nil {
				t.Fatal(err)
			}
			reader, _, err := indexhnsw.Open(ctx, artifactPath)
			if err != nil {
				t.Fatal(err)
			}
			priorHeader := generationHeaderFromHNSW(reader.Header())
			_ = reader.Close()
			manifest := publication.manifest
			manifest.Header = priorHeader
			manifest.FileBytes, manifest.FileSHA256 = metadata.Bytes, metadata.SHA256
			manifest.HeaderSHA256, manifest.IDsSHA256 = metadata.HeaderSHA256, metadata.IDsSHA256
			manifest.VectorsSHA256, manifest.GraphSHA256 = metadata.VectorsSHA256, metadata.GraphSHA256
			manifest.ManifestDigest, err = manifestDigest(manifest)
			if err != nil {
				t.Fatal(err)
			}
			if err := writeJSONAtomic(directory, manifestName, manifest); err != nil {
				t.Fatal(err)
			}
			restarted, err := Open(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			handle, err := restarted.OpenActive(ctx, request.Header.IndexVersionID, request.Header.PartitionID)
			if err != nil {
				t.Fatal(err)
			}
			defer handle.Close()
			if handle.Manifest().Header.Version != item.version {
				t.Fatalf("prior HNSW version = %d, want %d", handle.Manifest().Header.Version, item.version)
			}
			result, err := handle.HNSWReader().Search(query, indexhnsw.SearchOptions{Limit: 2, Effort: 4, MaximumCandidates: 64})
			if err != nil || len(result.Candidates) != 2 {
				t.Fatalf("prior Search() result=%+v error=%v", result, err)
			}
		})
	}
}

func TestFailedHNSWReplacementLeavesServingPredecessor(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	firstRequest, _ := hnswBuildRequest(t, 1, "")
	first, err := store.BeginBuild(ctx, firstRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	secondRequest, _ := hnswBuildRequest(t, 2, firstRequest.Header.GenerationID)
	second, err := store.BeginBuild(ctx, secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	artifactPath := filepath.Join(second.privateDir, hnswFileName)
	file, err := os.OpenFile(artifactPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, 48); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	if _, err := second.Activate(ctx); err == nil {
		t.Fatal("Activate() accepted a corrupt HNSW replacement")
	}
	active, err := store.OpenActive(ctx, firstRequest.Header.IndexVersionID, firstRequest.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	if active.Manifest().Header.GenerationID != firstRequest.Header.GenerationID {
		t.Fatalf("active generation = %s, want predecessor %s", active.Manifest().Header.GenerationID, firstRequest.Header.GenerationID)
	}
}

func TestStoreReopensLegacyFlatManifestWithoutMaterializerField(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	request := buildRequest(1, "")
	publication, err := store.BeginBuild(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	legacy := publication.manifest
	legacy.MaterializerVersion = ""
	legacy.ManifestDigest, err = manifestDigest(legacy)
	if err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(root, "generations", string(request.Header.GenerationID))
	if err := writeJSONAtomic(directory, manifestName, legacy); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := restarted.OpenActive(ctx, request.Header.IndexVersionID, request.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if handle.Manifest().ArtifactManifest().MaterializerVersion != FlatMaterializerVersion {
		t.Fatalf("legacy materializer = %q", handle.Manifest().ArtifactManifest().MaterializerVersion)
	}
}

func TestStoreExactGenerationReplayIsIdempotent(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	request := buildRequest(1, "")
	first, err := store.BeginBuild(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	replay, err := store.BeginBuild(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replay.Activate(ctx); err != nil {
		t.Fatalf("Activate(exact replay) error = %v", err)
	}
	manifests, err := store.ActiveManifests(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifests) != 1 || manifests[0].ManifestDigest != first.manifest.ManifestDigest {
		t.Fatalf("replayed manifests = %#v", manifests)
	}
}

func TestProjectionPublicationRollbackPreservesPreviousGeneration(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	firstRequest := buildRequest(1, "")
	first, err := store.BeginBuild(ctx, firstRequest)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := first.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	secondRequest := buildRequest(2, firstRequest.Header.GenerationID)
	second, err := store.BeginBuild(ctx, secondRequest)
	if err != nil {
		t.Fatal(err)
	}
	expected := projection.CheckpointExpectation{
		ProjectionID: first.Manifest().ProjectionID, Exists: true,
		Published: first.Manifest().Source, ConfigurationEpoch: first.Manifest().ConfigurationEpoch,
		FencingEpoch: first.Manifest().FencingEpoch, ArtifactGeneration: first.Manifest().Generation,
	}
	checkpointFailure := errors.New("checkpoint CAS lost")
	err = projection.PublishArtifact(ctx, projection.PublicationCandidate{Manifest: second.Manifest(), State: projection.StateReady, Artifact: second}, expected, projection.CheckpointCASFunc(func(context.Context, projection.Checkpoint, projection.CheckpointExpectation) error {
		return checkpointFailure
	}))
	if !errors.Is(err, checkpointFailure) {
		t.Fatalf("PublishArtifact() error = %v", err)
	}
	active, err := store.OpenActive(ctx, firstRequest.Header.IndexVersionID, firstRequest.Header.PartitionID)
	if err != nil {
		t.Fatal(err)
	}
	defer active.Close()
	if active.Manifest().Header.GenerationID != firstRequest.Header.GenerationID {
		t.Fatalf("rollback active generation = %s, want %s", active.Manifest().Header.GenerationID, firstRequest.Header.GenerationID)
	}
}

func TestStoreQuarantinesCorruptActiveGenerationAndFailsClosed(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	request := buildRequest(1, "")
	publication, err := store.BeginBuild(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.Activate(ctx); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "generations", string(request.Header.GenerationID), flatFileName)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, 32); err != nil {
		t.Fatal(err)
	}
	_ = file.Close()
	recovered, err := Open(ctx, root)
	if err != nil {
		t.Fatalf("Open(corrupt active) should quarantine and fence the generation: %v", err)
	}
	if _, err := recovered.OpenActive(ctx, request.Header.IndexVersionID, request.Header.PartitionID); !errors.Is(err, ErrCorruptArtifact) {
		t.Fatalf("OpenActive(corrupt active) error = %v", err)
	}
	restarted, err := Open(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.OpenActive(ctx, request.Header.IndexVersionID, request.Header.PartitionID); !errors.Is(err, ErrCorruptArtifact) {
		t.Fatalf("OpenActive(restarted fenced active) error = %v", err)
	}
	entries, err := os.ReadDir(filepath.Join(root, "quarantine"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("corrupt active generation was not quarantined")
	}
}

func TestStoreQuarantinesIncompleteAndInactiveCorruptArtifacts(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	for _, path := range []string{filepath.Join(root, "private", "leftover.building"), filepath.Join(root, "generations", uuid.NewString())} {
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(path, "unknown"), []byte("corrupt"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	store, err := Open(ctx, root)
	if err != nil {
		t.Fatalf("Open() should quarantine inactive artifacts: %v", err)
	}
	manifests, err := store.Manifests(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifests) != 0 {
		t.Fatalf("quarantined store manifests = %#v", manifests)
	}
	entries, err := os.ReadDir(filepath.Join(root, "quarantine"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("quarantine entries = %d, want 2", len(entries))
	}
}

func TestStoreRejectsStaleLocalPublicationExpectation(t *testing.T) {
	ctx := context.Background()
	store, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	request := buildRequest(1, indexmodel.IndexGenerationID(uuid.NewString()))
	publication, err := store.BeginBuild(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := publication.Activate(ctx); !errors.Is(err, ErrPublicationConflict) {
		t.Fatalf("Activate(stale) error = %v", err)
	}
	if err := publication.Abort(ctx); err != nil {
		t.Fatal(err)
	}
}

func hnswBuildRequest(t *testing.T, epoch uint64, expected indexmodel.IndexGenerationID) (BuildRequest, []float32) {
	t.Helper()
	request := buildRequest(epoch, expected)
	request.Header.Algorithm = indexmodel.AlgorithmHNSW
	request.Header.GenerationID = indexmodel.StableGenerationID(request.Header.IndexVersionID, request.Header.PartitionKey, request.Header.NodeID, request.Header.BuildEpoch, request.Header.Algorithm)
	entries := []indexhnsw.Entry{
		{ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte("hnsw-a")).String(), Vector: []float32{1, 0, 0, 0}},
		{ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte("hnsw-b")).String(), Vector: []float32{0.8, 0.2, 0, 0}},
		{ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte("hnsw-c")).String(), Vector: []float32{0, 1, 0, 0}},
		{ID: uuid.NewSHA1(uuid.NameSpaceOID, []byte("hnsw-d")).String(), Vector: []float32{-1, 0, 0, 0}},
	}
	graph, err := indexhnsw.Build(entries, indexhnsw.DefaultConfiguration(4, indexmodel.MetricInnerProduct))
	if err != nil {
		t.Fatal(err)
	}
	request.EmbeddingIDs = nil
	request.HNSWGraph = graph
	return request, []float32{1, 0, 0, 0}
}

func buildRequest(epoch uint64, expected indexmodel.IndexGenerationID) BuildRequest {
	versionID := indexmodel.StableIndexVersionID("store-version")
	partitionID := indexmodel.StablePartitionID(versionID, indexmodel.SinglePartitionKey)
	populationID := indexmodel.StableSecurityPopulationID("space", "00000000-0000-0000-0000-000000000301")
	fingerprint, _ := indexmodel.RequestDigest("configuration")
	header := GenerationHeader{
		IndexVersionID: versionID, PartitionID: partitionID, PartitionKey: indexmodel.SinglePartitionKey,
		NodeID: 7, BuildEpoch: epoch, Algorithm: indexmodel.AlgorithmFlat,
		BuildRevision: 10, AppliedRevision: 12 + epoch, DurableRevision: 12 + epoch,
		EmbeddingTypeID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("type")).String(), EmbeddingTypeFingerprint: fingerprint, ConfigurationFingerprint: fingerprint,
		SecurityPopulation: indexmodel.SecurityPopulationBinding{SecurityPopulationID: populationID, SecurityPopulationVersionID: indexmodel.StableSecurityPopulationVersionID(populationID, 1, fingerprint), MembershipPolicyFingerprint: fingerprint},
		CreateTime:         time.Date(2027, 4, 5, 6, 7, int(epoch), 0, time.UTC),
	}
	header.GenerationID = indexmodel.StableGenerationID(versionID, header.PartitionKey, header.NodeID, header.BuildEpoch, header.Algorithm)
	scope := projection.Scope{SpaceID: "space", DomainID: "00000000-0000-0000-0000-000000000301"}
	projectionID, err := projection.IDFor(projection.KindVectorIndex, scope, "vector-index/"+string(versionID)+"/"+string(partitionID))
	if err != nil {
		panic(err)
	}
	return BuildRequest{
		Header: header, EmbeddingIDs: []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}, ExpectedActiveGenerationID: expected,
		ProjectionID: projectionID, Scope: scope, ConfigurationEpoch: 1, FencingEpoch: epoch,
	}
}
