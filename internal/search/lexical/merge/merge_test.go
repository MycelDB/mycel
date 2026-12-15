package merge

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const mergeField = "11111111-1111-4111-8111-111111111111"

func TestSnapshotMergeAppliesLatestRevisionAndDeletionWithoutReanalysis(t *testing.T) {
	binding := mergeBinding()
	firstBinding := binding
	firstBinding.SourceRevision = 8
	first := mergeSnapshot(t, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 7, "graph"), mergeDocument("00000000-0000-4000-8000-000000000082", 7, "storage")}, 1, firstBinding)
	second := mergeSnapshot(t, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "memory"), mergeDocument("00000000-0000-4000-8000-000000000083", 8, "graph")}, 2, binding)
	merged, err := Snapshots([]lexicaltarget.Snapshot{first, second}, DeletionOverlay{"00000000-0000-4000-8000-000000000082": 9})
	if err != nil {
		t.Fatal(err)
	}
	expected := mergeSnapshot(t, []lexicaldocument.Document{mergeDocument("00000000-0000-4000-8000-000000000081", 8, "memory"), mergeDocument("00000000-0000-4000-8000-000000000083", 8, "graph")}, 3, binding)
	if !reflect.DeepEqual(merged.Documents, expected.Documents) || !reflect.DeepEqual(merged.Fields, expected.Fields) || !reflect.DeepEqual(merged.Index, expected.Index) || !reflect.DeepEqual(merged.Statistics, expected.Statistics) {
		t.Fatalf("merged snapshot differs\nmerged=%+v\nexpected=%+v", merged, expected)
	}

	directory := privateMergeDir(t)
	path := filepath.Join(directory, "merged.mycllex")
	metadata, err := lexicaltarget.WriteSnapshotFile(context.Background(), path, "00000000-0000-4000-8000-000000000201", "00000000-0000-4000-8000-000000000050", merged)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lexicaltarget.Open(context.Background(), path, lexicaltarget.OpenOptions{ExpectedSHA256: metadata.SHA256, ExpectedBinding: &binding})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	reopened, err := reader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	corpus, err := lexicalranking.NewCorpus([]lexicaltarget.Snapshot{reopened})
	if err != nil {
		t.Fatal(err)
	}
	response, err := corpus.Search(lexicalranking.SearchRequest{Expression: lexicalranking.Term("graph"), EligibleDocumentIDs: []string{"00000000-0000-4000-8000-000000000081", "00000000-0000-4000-8000-000000000082", "00000000-0000-4000-8000-000000000083"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 1 || response.Results[0].DocumentID != "00000000-0000-4000-8000-000000000083" {
		t.Fatalf("merged results = %+v", response.Results)
	}
}

func TestSizeTierSelectionIsDeterministicAndDoesNotMixTiers(t *testing.T) {
	candidates := []SegmentCandidate{{SegmentID: "00000000-0000-4000-8000-000000000004", Bytes: 90}, {SegmentID: "00000000-0000-4000-8000-000000000003", Bytes: 80}, {SegmentID: "00000000-0000-4000-8000-000000000002", Bytes: 70}, {SegmentID: "00000000-0000-4000-8000-000000000001", Bytes: 160}}
	selected, err := SelectSizeTier(candidates, TierPolicy{BaseBytes: 100, FanIn: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(selected) != 3 || selected[0].Bytes != 70 || selected[1].Bytes != 80 || selected[2].Bytes != 90 {
		t.Fatalf("selected tier = %+v", selected)
	}
	if none, err := SelectSizeTier(candidates, TierPolicy{BaseBytes: 100, FanIn: 4}); err != nil || none != nil {
		t.Fatalf("unexpected mixed-tier selection = %+v err=%v", none, err)
	}
}

func TestMutableBufferFreezesAtDeterministicBounds(t *testing.T) {
	now := time.Unix(100, 0)
	buffer, err := NewMutableBuffer(BufferLimits{MaximumDocuments: 2, MaximumBytes: 1 << 20, MaximumAge: time.Minute, MaximumRevisionLag: 10}, now)
	if err != nil {
		t.Fatal(err)
	}
	first := mergeDocument("00000000-0000-4000-8000-000000000082", 7, "graph")
	second := mergeDocument("00000000-0000-4000-8000-000000000081", 8, "memory")
	if err := buffer.Add(first); err != nil {
		t.Fatal(err)
	}
	first.Fields[0].Values[0].Tokens[0].Term = "mutated-after-add"
	if buffer.ShouldFreeze(now.Add(30*time.Second), 8) {
		t.Fatal("buffer froze before a threshold")
	}
	if err := buffer.Add(second); err != nil {
		t.Fatal(err)
	}
	if !buffer.ShouldFreeze(now.Add(30*time.Second), 8) {
		t.Fatal("buffer did not freeze at document threshold")
	}
	frozen := buffer.Freeze(now.Add(30 * time.Second))
	if len(frozen) != 2 || frozen[0].ID != second.ID || frozen[1].ID != first.ID || frozen[1].Fields[0].Values[0].Tokens[0].Term != "graph" || buffer.ShouldFreeze(now.Add(2*time.Minute), 100) {
		t.Fatalf("frozen documents = %+v", frozen)
	}
}

func mergeSnapshot(t *testing.T, documents []lexicaldocument.Document, ordinal int, binding lexicaltarget.Binding) lexicaltarget.Snapshot {
	t.Helper()
	directory := privateMergeDir(t)
	path := filepath.Join(directory, "segment.mycllex")
	input := lexicaltarget.BuildInput{SegmentID: uuid.NewSHA1(uuid.NameSpaceURL, []byte{byte(ordinal)}).String(), IndexVersionID: "00000000-0000-4000-8000-000000000050", Binding: binding, Documents: documents}
	metadata, err := lexicaltarget.WriteFile(context.Background(), path, input)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lexicaltarget.Open(context.Background(), path, lexicaltarget.OpenOptions{ExpectedSHA256: metadata.SHA256, ExpectedBinding: &binding})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	snapshot, err := reader.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func mergeDocument(id string, revision uint64, terms ...string) lexicaldocument.Document {
	tokens := make([]lexicalanalyzer.PipelineToken, len(terms))
	for index, term := range terms {
		tokens[index] = lexicalanalyzer.PipelineToken{Term: term, Position: uint32(index), PositionIncrement: 1, StartByte: uint32(index * 8), EndByte: uint32(index*8 + len(term))}
	}
	return lexicaldocument.Document{ID: id, ProjectionID: "00000000-0000-4000-8000-000000000060", OwnerKind: derivedmodel.EntityKindNode, OwnerID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("owner-"+id)).String(), DomainID: "00000000-0000-4000-8000-000000000010", SourceRevision: revision, Fields: []lexicaldocument.Field{{LexicalFieldID: mergeField, SourceFieldID: "00000000-0000-4000-8000-000000000061", IndexAnalyzerVersionID: "00000000-0000-4000-8000-000000000062", SearchAnalyzerVersionID: "00000000-0000-4000-8000-000000000063", IndexAnalyzerCompatibilityFingerprint: mergeDigest("index"), SearchAnalyzerCompatibilityFingerprint: mergeDigest("search"), EmitPositions: true, EmitOffsets: true, Length: uint32(len(tokens)), Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: revision, Tokens: tokens}}}}}
}

func mergeBinding() lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: mergeDigest("structure"), DocumentPlanFingerprint: mergeDigest("plan"), DomainID: "00000000-0000-4000-8000-000000000010", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: mergeDigest("population"), SourceRevision: 9}
}

func mergeDigest(seed string) string {
	value := uuid.NewSHA1(uuid.NameSpaceOID, []byte(seed))
	return fmt.Sprintf("%x%x", value[:], value[:])
}

func privateMergeDir(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	return directory
}
