package orchestration

import (
	"context"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	"github.com/myceldb/mycel/internal/encryption"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	"github.com/myceldb/mycel/internal/maintenance/scheduler"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicalshadow "github.com/myceldb/mycel/internal/search/lexical/shadow"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

type fakeSource struct {
	snapshot Snapshot
	changes  []Change
}

func (f *fakeSource) CertifiedSnapshot(context.Context, indexmodel.IndexVersionID, uint64) (Snapshot, error) {
	return f.snapshot, nil
}

func (f *fakeSource) ReplayCommitted(_ context.Context, _ indexmodel.IndexVersionID, _, _ uint64, apply func(Change) error) error {
	for _, change := range f.changes {
		if err := apply(change); err != nil {
			return err
		}
	}
	return nil
}

func TestManagerBuildsNonServingGenerationFromSnapshotAndReplay(t *testing.T) {
	version := orchestrationVersion()
	binding := orchestrationBinding(8)
	upsert := orchestrationDocument("00000000-0000-4000-8000-000000000082", 7, "memory")
	sameRevision := orchestrationDocument("00000000-0000-4000-8000-000000000083", 7, "storage")
	source := &fakeSource{snapshot: Snapshot{Revision: 5, Certified: true, SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID), Documents: []lexicaldocument.Document{orchestrationDocument("00000000-0000-4000-8000-000000000081", 5, "graph")}}, changes: []Change{{Revision: 7, Document: &upsert}, {Revision: 7, Document: &sameRevision}, {Revision: 8, DeleteID: "00000000-0000-4000-8000-000000000081"}}}
	maintenance, err := scheduler.New(scheduler.Config{MaximumConcurrent: 2, MaximumPerDomain: 1, MaximumCPUUnits: 2, MaximumMemoryBytes: 128 << 20, MaximumIOBytes: 128 << 20})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(t.TempDir(), maintenance, source)
	if err != nil {
		t.Fatal(err)
	}
	request := BuildRequest{Version: version, SecurityPopulationClass: indexmodel.SecurityPopulationHomogeneous, Binding: binding, SnapshotRevision: 5, TargetRevision: 8}
	status, err := manager.Build(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if status.State != BuildStateReady || status.ManifestDigest == "" || status.GenerationDigest == "" || status.DiagnosticCode != "" {
		t.Fatalf("status = %+v", status)
	}
	if usage := maintenance.Snapshot(); usage.Concurrent != 0 {
		t.Fatalf("scheduler permit leaked: %+v", usage)
	}
	store, err := lexicalmerge.OpenStore(context.Background(), manager.dataRoot, string(version.ID), binding)
	if err != nil {
		t.Fatal(err)
	}
	pin, err := store.Pin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	snapshots := make([]lexicaltarget.Snapshot, len(pin.Readers))
	for index, reader := range pin.Readers {
		snapshots[index], err = reader.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
	}
	corpus, err := lexicalranking.NewCorpus(snapshots)
	if err != nil {
		t.Fatal(err)
	}
	response, err := corpus.Search(lexicalranking.SearchRequest{Expression: lexicalranking.Term("memory"), EligibleDocumentIDs: []string{"00000000-0000-4000-8000-000000000081", "00000000-0000-4000-8000-000000000082"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 1 || response.Results[0].DocumentID != "00000000-0000-4000-8000-000000000082" {
		t.Fatalf("target results = %+v", response.Results)
	}
	second, err := manager.Build(context.Background(), request)
	if err != nil || second.ManifestDigest != status.ManifestDigest {
		t.Fatalf("idempotent build = %+v err=%v", second, err)
	}
	request.Binding = orchestrationBinding(9)
	request.TargetRevision = 9
	request.ExpectedPredecessor = status.ManifestDigest
	advanced, err := manager.Build(context.Background(), request)
	if err != nil || advanced.ManifestDigest == status.ManifestDigest || advanced.TargetRevision != 9 {
		t.Fatalf("advanced build = %+v err=%v", advanced, err)
	}
}

func TestNonServingShadowComparisonMatchesDeterministicRebuild(t *testing.T) {
	ctx := context.Background()
	version := orchestrationVersion()
	binding := orchestrationBinding(5)
	document := orchestrationDocument("00000000-0000-4000-8000-000000000081", 5, "graph")
	source := &fakeSource{snapshot: Snapshot{Revision: 5, Certified: true, SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID), Documents: []lexicaldocument.Document{document}}}
	maintenance, _ := scheduler.New(scheduler.Config{MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 1, MaximumMemoryBytes: 64 << 20, MaximumIOBytes: 64 << 20})
	request := BuildRequest{Version: version, SecurityPopulationClass: indexmodel.SecurityPopulationHomogeneous, Binding: binding, SnapshotRevision: 5, TargetRevision: 5}
	roots := []string{t.TempDir(), t.TempDir()}
	statuses := make([]Status, len(roots))
	corpora := make([]*lexicalranking.Corpus, len(roots))
	for index, root := range roots {
		manager, err := NewManager(root, maintenance, source)
		if err != nil {
			t.Fatal(err)
		}
		statuses[index], err = manager.Build(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		store, err := lexicalmerge.OpenStore(ctx, root, string(version.ID), binding)
		if err != nil {
			t.Fatal(err)
		}
		pin, err := store.Pin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		snapshots := make([]lexicaltarget.Snapshot, len(pin.Readers))
		for readerIndex, reader := range pin.Readers {
			snapshots[readerIndex], err = reader.Snapshot()
			if err != nil {
				t.Fatal(err)
			}
		}
		_ = pin.Close()
		corpora[index], err = lexicalranking.NewCorpus(snapshots)
		if err != nil {
			t.Fatal(err)
		}
	}
	evidence := orchestrationDigest("analyzer-evidence")
	report, err := lexicalshadow.Compare(ctx, corpora[0], corpora[1], []lexicalshadow.Query{{ID: "Q-001", Request: lexicalranking.SearchRequest{Expression: lexicalranking.Term("graph"), EligibleDocumentIDs: []string{document.ID}}, TargetAnalyzerEvidenceDigest: evidence, ReferenceAnalyzerEvidenceDigest: evidence}}, lexicalshadow.Options{FirstGenerationDigest: statuses[0].GenerationDigest, RebuiltGenerationDigest: statuses[1].GenerationDigest})
	if err != nil || !report.Passed || report.QueriesChecked != 1 {
		t.Fatalf("shadow report = %+v err=%v", report, err)
	}
}

func TestManagerEncryptsArtifactsBeforeManifestReferenceWhenConfigured(t *testing.T) {
	ctx := context.Background()
	version := orchestrationVersion()
	binding := orchestrationBinding(5)
	source := &fakeSource{snapshot: Snapshot{Revision: 5, Certified: true, SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID), Documents: []lexicaldocument.Document{orchestrationDocument("00000000-0000-4000-8000-000000000081", 5, "graph")}}}
	maintenance, _ := scheduler.New(scheduler.Config{MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 1, MaximumMemoryBytes: 64 << 20, MaximumIOBytes: 64 << 20})
	service, err := encryption.NewService(ctx, encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: base64.StdEncoding.EncodeToString(make([]byte, 32))})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	manager, err := NewManagerWithOptions(root, maintenance, source, ManagerOptions{Encryption: service})
	if err != nil {
		t.Fatal(err)
	}
	status, err := manager.Build(ctx, BuildRequest{Version: version, SecurityPopulationClass: indexmodel.SecurityPopulationHomogeneous, Binding: binding, SnapshotRevision: 5, TargetRevision: 5})
	if err != nil {
		t.Fatal(err)
	}
	store, err := lexicalmerge.OpenStoreWithOptions(ctx, root, string(version.ID), binding, lexicalmerge.StoreOptions{Encryption: service})
	if err != nil {
		t.Fatal(err)
	}
	manifest, ok := store.Current()
	if !ok || len(manifest.Segments) != 1 || !manifest.Segments[0].Encrypted || manifest.Segments[0].SHA256 == manifest.Segments[0].PlaintextSHA256 || status.GenerationDigest != manifest.ContentDigest {
		t.Fatalf("encrypted manifest = %+v/%t status=%+v", manifest, ok, status)
	}
	secondRoot := t.TempDir()
	secondManager, err := NewManagerWithOptions(secondRoot, maintenance, source, ManagerOptions{Encryption: service})
	if err != nil {
		t.Fatal(err)
	}
	secondStatus, err := secondManager.Build(ctx, BuildRequest{Version: version, SecurityPopulationClass: indexmodel.SecurityPopulationHomogeneous, Binding: binding, SnapshotRevision: 5, TargetRevision: 5})
	if err != nil {
		t.Fatal(err)
	}
	if secondStatus.GenerationDigest != status.GenerationDigest {
		t.Fatalf("encrypted rebuild content digest drifted: %s != %s", secondStatus.GenerationDigest, status.GenerationDigest)
	}
}

func TestManagerRejectsUncertifiedOrMixedPopulation(t *testing.T) {
	version := orchestrationVersion()
	maintenance, _ := scheduler.New(scheduler.Config{MaximumConcurrent: 1, MaximumPerDomain: 1, MaximumCPUUnits: 1, MaximumMemoryBytes: 64 << 20, MaximumIOBytes: 64 << 20})
	source := &fakeSource{snapshot: Snapshot{Revision: 5, Certified: false, SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID)}}
	manager, _ := NewManager(t.TempDir(), maintenance, source)
	request := BuildRequest{Version: version, SecurityPopulationClass: indexmodel.SecurityPopulationHomogeneous, Binding: orchestrationBinding(5), SnapshotRevision: 5, TargetRevision: 5}
	status, err := manager.Build(context.Background(), request)
	if err == nil || status.State != BuildStateFailed || status.DiagnosticCode != "SECURITY_POPULATION" {
		t.Fatalf("uncertified build status=%+v err=%v", status, err)
	}
	request.SecurityPopulationClass = indexmodel.SecurityPopulationMixed
	if _, err := manager.Build(context.Background(), request); err == nil {
		t.Fatal("mixed population build was accepted")
	}
}

func orchestrationVersion() indexmodel.Version {
	return indexmodel.Version{ID: "00000000-0000-4000-8000-000000000050", SpaceID: "00000000-0000-4000-8000-000000000001", DomainID: "00000000-0000-4000-8000-000000000010", Kind: indexmodel.KindLexical, LexicalConfiguration: &indexmodel.LexicalConfiguration{}, SecurityPopulation: indexmodel.SecurityPopulationBinding{SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: orchestrationDigest("population")}, StructuralFingerprint: orchestrationDigest("structure"), Lifecycle: indexmodel.VersionLifecyclePreparing}
}

func orchestrationBinding(revision uint64) lexicaltarget.Binding {
	version := orchestrationVersion()
	return lexicaltarget.Binding{IndexStructuralFingerprint: version.StructuralFingerprint, DocumentPlanFingerprint: orchestrationDigest("plan"), DomainID: version.DomainID, SecurityPopulationID: string(version.SecurityPopulation.SecurityPopulationID), SecurityPopulationVersionID: string(version.SecurityPopulation.SecurityPopulationVersionID), MembershipPolicyFingerprint: version.SecurityPopulation.MembershipPolicyFingerprint, SourceRevision: revision}
}

func orchestrationDocument(id string, revision uint64, term string) lexicaldocument.Document {
	token := lexicalanalyzer.PipelineToken{Term: term, Position: 0, PositionIncrement: 1, StartByte: 0, EndByte: uint32(len(term))}
	return lexicaldocument.Document{ID: id, ProjectionID: "00000000-0000-4000-8000-000000000060", OwnerKind: derivedmodel.EntityKindNode, OwnerID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("owner-"+id)).String(), DomainID: "00000000-0000-4000-8000-000000000010", SourceRevision: revision, Fields: []lexicaldocument.Field{{LexicalFieldID: "11111111-1111-4111-8111-111111111111", SourceFieldID: "00000000-0000-4000-8000-000000000061", IndexAnalyzerVersionID: "00000000-0000-4000-8000-000000000062", SearchAnalyzerVersionID: "00000000-0000-4000-8000-000000000063", IndexAnalyzerCompatibilityFingerprint: orchestrationDigest("index"), SearchAnalyzerCompatibilityFingerprint: orchestrationDigest("search"), EmitPositions: true, EmitOffsets: true, Length: 1, Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: revision, Tokens: []lexicalanalyzer.PipelineToken{token}}}}}}
}

func orchestrationDigest(seed string) string {
	value := uuid.NewSHA1(uuid.NameSpaceOID, []byte(seed))
	return fmt.Sprintf("%x%x", value[:], value[:])
}
