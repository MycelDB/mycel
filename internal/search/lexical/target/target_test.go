package target

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicalcodec "github.com/myceldb/mycel/internal/search/lexical/codec"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

func TestBindingPopulationCompatibilityAllowsOnlyEarlierSourceFences(t *testing.T) {
	aggregate := targetBuildInput().Binding
	segment := aggregate
	segment.SourceRevision--
	if !segment.CompatibleAtOrBefore(aggregate) || !segment.CompatiblePopulation(aggregate) {
		t.Fatal("earlier compatible segment binding was rejected")
	}
	later := aggregate
	later.SourceRevision++
	if later.CompatibleAtOrBefore(aggregate) {
		t.Fatal("later segment source fence was accepted")
	}
	mixed := segment
	mixed.SecurityPopulationVersionID = "00000000-0000-4000-8000-000000000999"
	if mixed.CompatiblePopulation(aggregate) || mixed.CompatibleAtOrBefore(aggregate) {
		t.Fatal("mixed security population was accepted")
	}
}

func TestTargetSegmentDeterministicRoundTripAndIterator(t *testing.T) {
	input := targetBuildInput()
	first, firstMetadata, err := BuildBytes(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	second, secondMetadata, err := BuildBytes(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) || !reflect.DeepEqual(firstMetadata, secondMetadata) {
		t.Fatal("target segment bytes or metadata are not deterministic")
	}
	if string(first[:8]) != lexicalsegment.MagicString || string(first[len(first)-int(lexicalsegment.FooterBytes):len(first)-int(lexicalsegment.FooterBytes)+8]) != lexicalsegment.FooterMagicString {
		t.Fatal("target segment format identity is missing")
	}
	assertTargetGolden(t, firstMetadata)
	directory := privateTempDir(t)
	path := filepath.Join(directory, "segment.mycllex")
	metadata, err := WriteFile(context.Background(), path, input)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(metadata, firstMetadata) {
		t.Fatalf("written metadata differs: %+v != %+v", metadata, firstMetadata)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("file mode = %o, want 600", info.Mode().Perm())
	}
	reader, err := Open(context.Background(), path, OpenOptions{ExpectedSegmentID: input.SegmentID, ExpectedIndexVersionID: input.IndexVersionID, ExpectedSHA256: metadata.SHA256, ExpectedBinding: &input.Binding})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if reader.SegmentID() != input.SegmentID || reader.IndexVersionID() != input.IndexVersionID || reader.Metadata().SHA256 != metadata.SHA256 {
		t.Fatalf("reader identity/metadata drifted: segment=%s version=%s metadata=%+v", reader.SegmentID(), reader.IndexVersionID(), reader.Metadata())
	}
	documents, err := reader.Documents()
	if err != nil || len(documents) != 2 || documents[0].LocalID != 1 || documents[1].LocalID != 2 {
		t.Fatalf("documents=%+v err=%v", documents, err)
	}
	fields, err := reader.Fields()
	if err != nil || len(fields) != 3 {
		t.Fatalf("fields=%+v err=%v", fields, err)
	}
	statistics, err := reader.Statistics()
	if err != nil {
		t.Fatal(err)
	}
	if statistics.LiveDocuments != 2 || statistics.FieldRecords != 3 || statistics.Postings != 5 || statistics.Positions != 6 || statistics.Offsets != 6 {
		t.Fatalf("statistics = %+v", statistics)
	}
	graph := findTermStatistic(t, statistics.GlobalTerms, "graph")
	if graph.DocumentFrequency != 2 || graph.TermFrequency != 3 {
		t.Fatalf("graph statistics = %+v", graph)
	}

	iterator, err := reader.Postings(testFieldID(), "graph")
	if err != nil {
		t.Fatal(err)
	}
	if iterator.State() != lexicalsegment.IteratorBeforeFirst {
		t.Fatalf("initial state = %s", iterator.State())
	}
	positioned, err := iterator.Advance(context.Background(), 2)
	if err != nil || !positioned || iterator.State() != lexicalsegment.IteratorPositioned {
		t.Fatalf("Advance() positioned=%t state=%s err=%v", positioned, iterator.State(), err)
	}
	posting, err := iterator.Current()
	if err != nil || posting.DocumentID != 2 || posting.Frequency() != 1 {
		t.Fatalf("current posting=%+v err=%v", posting, err)
	}
	positioned, err = iterator.Advance(context.Background(), 1)
	if err != nil || !positioned {
		t.Fatalf("monotonic Advance() positioned=%t err=%v", positioned, err)
	}
	same, _ := iterator.Current()
	if same.DocumentID != posting.DocumentID {
		t.Fatal("Advance() moved backwards")
	}
	if ok, err := iterator.Next(context.Background()); err != nil || ok || iterator.State() != lexicalsegment.IteratorExhausted {
		t.Fatalf("Next() after final posting ok=%t state=%s err=%v", ok, iterator.State(), err)
	}
	if ok, err := iterator.Next(context.Background()); err != nil || ok {
		t.Fatalf("exhausted Next() ok=%t err=%v", ok, err)
	}

	cancelled, err := reader.Postings(testFieldID(), "memory")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if ok, err := cancelled.Next(ctx); ok || !errors.Is(err, context.Canceled) || cancelled.State() != lexicalsegment.IteratorFailed {
		t.Fatalf("cancelled iterator ok=%t state=%s err=%v", ok, cancelled.State(), err)
	}
	if ok, err := cancelled.Next(context.Background()); ok || !errors.Is(err, context.Canceled) {
		t.Fatalf("failed iterator was not sticky: ok=%t err=%v", ok, err)
	}
}

func TestTargetBuildAdmissionFailsBeforeCodecAllocation(t *testing.T) {
	input := targetBuildInput()
	tokens := make([]lexicalanalyzer.PipelineToken, 140_000)
	for index := range tokens {
		tokens[index] = lexicalanalyzer.PipelineToken{Term: "x", Position: uint32(index), PositionIncrement: 1, StartByte: uint32(index), EndByte: uint32(index + 1)}
	}
	input.Documents = input.Documents[:1]
	input.Documents[0].Fields = input.Documents[0].Fields[:1]
	input.Documents[0].Fields[0].Length = uint32(len(tokens))
	input.Documents[0].Fields[0].Values[0].Tokens = tokens
	if _, _, err := BuildBytes(context.Background(), input); !errors.Is(err, ErrAdmission) {
		t.Fatalf("build admission error = %v", err)
	}
}

func TestSnapshotBuildAdmissionFailsBeforeCodecAllocation(t *testing.T) {
	payload, _, err := BuildBytes(context.Background(), targetBuildInput())
	if err != nil {
		t.Fatal(err)
	}
	reader, err := openBytes(payload, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := reader.Snapshot()
	_ = reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Index.Terms[0].Postings[0].Occurrences = make([]lexicalcodec.Occurrence, 140_000)
	if _, _, err := BuildSnapshotBytes(context.Background(), "00000000-0000-4000-8000-000000000102", snapshot.IndexVersionID, snapshot); !errors.Is(err, ErrAdmission) {
		t.Fatalf("snapshot build admission error = %v", err)
	}
}

func TestSnapshotRewritesWithoutSourceReanalysis(t *testing.T) {
	directory := privateTempDir(t)
	input := targetBuildInput()
	originalPath := filepath.Join(directory, "original.mycllex")
	if _, err := WriteFile(context.Background(), originalPath, input); err != nil {
		t.Fatal(err)
	}
	original, err := Open(context.Background(), originalPath, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := original.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	_ = original.Close()
	rewrittenPath := filepath.Join(directory, "rewritten.mycllex")
	segmentID := "00000000-0000-4000-8000-000000000102"
	metadata, err := WriteSnapshotFile(context.Background(), rewrittenPath, segmentID, input.IndexVersionID, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	rewritten, err := Open(context.Background(), rewrittenPath, OpenOptions{ExpectedSegmentID: segmentID, ExpectedSHA256: metadata.SHA256, ExpectedBinding: &input.Binding})
	if err != nil {
		t.Fatal(err)
	}
	defer rewritten.Close()
	got, err := rewritten.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(snapshot.Documents, got.Documents) || !reflect.DeepEqual(snapshot.Fields, got.Fields) || !reflect.DeepEqual(snapshot.Index, got.Index) || !reflect.DeepEqual(snapshot.Statistics, got.Statistics) {
		t.Fatalf("source-free snapshot rewrite drifted\noriginal=%+v\nrewritten=%+v", snapshot, got)
	}
}

func TestTargetSegmentOmitsOptionalOffsetsWhenUnconfigured(t *testing.T) {
	input := targetBuildInput()
	for documentIndex := range input.Documents {
		for fieldIndex := range input.Documents[documentIndex].Fields {
			input.Documents[documentIndex].Fields[fieldIndex].EmitOffsets = false
		}
	}
	payload, metadata, err := BuildBytes(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	if metadata.OffsetCount != 0 {
		t.Fatalf("offset count = %d", metadata.OffsetCount)
	}
	if _, present := metadata.SectionSHA256[lexicalsegment.SectionOffsets]; present {
		t.Fatal("optional offsets section was emitted")
	}
	reader, err := openBytes(payload, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	statistics, err := reader.Statistics()
	if err != nil || statistics.Offsets != 0 {
		t.Fatalf("statistics=%+v err=%v", statistics, err)
	}
}

func TestTargetSegmentFailureClassifications(t *testing.T) {
	inconsistent := targetBuildInput()
	inconsistent.Documents[1].Fields[0].SearchAnalyzerVersionID = "00000000-0000-4000-8000-000000000099"
	if _, _, err := BuildBytes(context.Background(), inconsistent); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("field compatibility error = %v", err)
	}
	wrongDomain := targetBuildInput()
	wrongDomain.Documents[1].DomainID = "00000000-0000-4000-8000-000000000011"
	if _, _, err := BuildBytes(context.Background(), wrongDomain); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("domain compatibility error = %v", err)
	}

	input := targetBuildInput()
	payload, _, err := BuildBytes(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	writeAndOpen := func(t *testing.T, raw []byte, options OpenOptions) error {
		t.Helper()
		path := filepath.Join(privateTempDir(t), "segment.mycllex")
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := Open(context.Background(), path, options)
		return err
	}

	corrupt := append([]byte(nil), payload...)
	corrupt[int(lexicalsegment.HeaderBytes)+1] ^= 0xff
	if err := writeAndOpen(t, corrupt, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("checksum corruption error = %v", err)
	}
	incompatible := append([]byte(nil), payload...)
	binary.LittleEndian.PutUint16(incompatible[8:10], lexicalsegment.FormatVersion+1)
	if err := writeAndOpen(t, incompatible, OpenOptions{}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("version incompatibility error = %v", err)
	}
	unknownFlags := append([]byte(nil), payload...)
	binary.LittleEndian.PutUint32(unknownFlags[12:16], 1)
	if err := writeAndOpen(t, unknownFlags, OpenOptions{}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("unknown header flags error = %v", err)
	}
	if err := writeAndOpen(t, payload, OpenOptions{ExpectedSHA256: strings.Repeat("0", 64)}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("manifest checksum error = %v", err)
	}
	binding := input.Binding
	binding.SourceRevision++
	if err := writeAndOpen(t, payload, OpenOptions{ExpectedBinding: &binding}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("binding incompatibility error = %v", err)
	}

	unknownRequired := mutateDirectory(t, payload, int(binary.LittleEndian.Uint16(payload[48:50]))-1, func(raw []byte) {
		binary.LittleEndian.PutUint16(raw[0:2], 99)
		binary.LittleEndian.PutUint16(raw[2:4], lexicalsegment.SectionFlagRequired)
	})
	if err := writeAndOpen(t, unknownRequired, OpenOptions{}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("unknown required section error = %v", err)
	}
	directoryOffset := binary.LittleEndian.Uint64(payload[len(payload)-int(lexicalsegment.FooterBytes)+16 : len(payload)-int(lexicalsegment.FooterBytes)+24])
	overlappingDirectory := mutateDirectory(t, payload, 0, func(raw []byte) {
		binary.LittleEndian.PutUint64(raw[8:16], directoryOffset)
	})
	if err := writeAndOpen(t, overlappingDirectory, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("directory overlap error = %v", err)
	}
	missingRequired := mutateDirectory(t, payload, 0, func(raw []byte) {
		binary.LittleEndian.PutUint16(raw[0:2], 0)
		binary.LittleEndian.PutUint16(raw[2:4], 0)
	})
	if err := writeAndOpen(t, missingRequired, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("missing required section error = %v", err)
	}
	unknownCodecVersion := mutateSectionPayload(t, payload, lexicalsegment.SectionDictionary, func(section []byte) {
		binary.LittleEndian.PutUint16(section[0:2], 2)
	})
	if err := writeAndOpen(t, unknownCodecVersion, OpenOptions{}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("unknown codec version error = %v", err)
	}
	semanticMismatch := mutateForwardSemantics(t, payload)
	if err := writeAndOpen(t, semanticMismatch, OpenOptions{}); !errors.Is(err, ErrIncompatible) {
		t.Fatalf("cross-section semantic mismatch error = %v", err)
	}
}

func TestPublishUsesIsolatedRootAndCancellationCleansTemporaryFile(t *testing.T) {
	root := t.TempDir()
	input := targetBuildInput()
	published, err := Publish(context.Background(), root, input)
	if err != nil {
		t.Fatal(err)
	}
	wantDirectory := filepath.Join(root, filepath.FromSlash(lexicalsegment.TargetRoot), input.IndexVersionID)
	if filepath.Dir(published.Path) != wantDirectory {
		t.Fatalf("published path = %s, want below %s", published.Path, wantDirectory)
	}
	if _, err := os.Stat(filepath.Join(root, "search", "lexical")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("legacy lexical root was created or inspected: %v", err)
	}
	if _, err := Publish(context.Background(), root, input); !errors.Is(err, os.ErrExist) {
		t.Fatalf("duplicate publication error = %v", err)
	}

	concurrentRoot := t.TempDir()
	results := make(chan error, 2)
	var publishers sync.WaitGroup
	for index := 0; index < 2; index++ {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			_, err := Publish(context.Background(), concurrentRoot, input)
			results <- err
		}()
	}
	publishers.Wait()
	close(results)
	var successes, conflicts int
	for err := range results {
		switch {
		case err == nil:
			successes++
		case errors.Is(err, os.ErrExist):
			conflicts++
		default:
			t.Fatalf("concurrent publication error = %v", err)
		}
	}
	if successes != 1 || conflicts != 1 {
		t.Fatalf("concurrent publication successes=%d conflicts=%d", successes, conflicts)
	}

	symlinkRoot := t.TempDir()
	if err := os.Mkdir(filepath.Join(symlinkRoot, "search"), 0o700); err != nil {
		t.Fatal(err)
	}
	external := t.TempDir()
	if err := os.Symlink(external, filepath.Join(symlinkRoot, filepath.FromSlash(lexicalsegment.TargetRoot))); err == nil {
		if _, err := Publish(context.Background(), symlinkRoot, input); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("symlink target root error = %v", err)
		}
	}

	cancelledPath := filepath.Join(root, "cancelled.tmp")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := writeFilePayload(ctx, cancelledPath, make([]byte, 2<<20)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled write error = %v", err)
	}
	if _, err := os.Stat(cancelledPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancelled temporary file remains: %v", err)
	}
}

func TestTargetReaderRejectsPublicPermissionsAndCloses(t *testing.T) {
	path := filepath.Join(privateTempDir(t), "segment.mycllex")
	if _, err := WriteFile(context.Background(), path, targetBuildInput()); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(filepath.Dir(path), "linked.mycllex")
	if err := os.Symlink(path, linkPath); err == nil {
		if _, err := Open(context.Background(), linkPath, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("symlink file error = %v", err)
		}
	}
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(context.Background(), path, OpenOptions{}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("public permission error = %v", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	reader, err := Open(context.Background(), path, OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Documents(); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed reader error = %v", err)
	}
}

func FuzzTargetOpenBytesNeverPanics(f *testing.F) {
	payload, _, err := BuildBytes(context.Background(), targetBuildInput())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(payload)
	f.Add([]byte("MYCLLEX1"))
	f.Fuzz(func(t *testing.T, payload []byte) {
		_, _ = openBytes(payload, OpenOptions{})
	})
}

func targetBuildInput() BuildInput {
	domainID := "00000000-0000-4000-8000-000000000010"
	projectionID := "00000000-0000-4000-8000-000000000060"
	fieldID := testFieldID()
	keywordFieldID := "00000000-0000-4000-8000-000000000071"
	documents := []lexicaldocument.Document{
		targetDocument("00000000-0000-4000-8000-000000000081", "00000000-0000-4000-8000-000000000091", domainID, projectionID, 8, []lexicaldocument.Field{
			targetField(fieldID, true, true, 8, []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: 8, Tokens: []lexicalanalyzer.PipelineToken{{Term: "graph", Position: 0, PositionIncrement: 1, StartByte: 0, EndByte: 5}, {Term: "memory", Position: 1, PositionIncrement: 1, StartByte: 6, EndByte: 12}, {Term: "graph", Position: 2, PositionIncrement: 1, StartByte: 13, EndByte: 18}}}}),
			targetField(keywordFieldID, true, true, 8, []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: 8, Tokens: []lexicalanalyzer.PipelineToken{{Term: "rfc-9110", Position: 0, PositionIncrement: 1, StartByte: 0, EndByte: 8}}}}),
		}),
		targetDocument("00000000-0000-4000-8000-000000000082", "00000000-0000-4000-8000-000000000092", domainID, projectionID, 9, []lexicaldocument.Field{
			targetField(fieldID, true, true, 9, []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: 9, Tokens: []lexicalanalyzer.PipelineToken{{Term: "graph", Position: 0, PositionIncrement: 1, StartByte: 0, EndByte: 5}, {Term: "store", Position: 1, PositionIncrement: 1, StartByte: 6, EndByte: 11}}}}),
		}),
	}
	return BuildInput{
		SegmentID: "00000000-0000-4000-8000-000000000101", IndexVersionID: "00000000-0000-4000-8000-000000000050",
		Binding:   Binding{IndexStructuralFingerprint: testDigest("index"), DocumentPlanFingerprint: testDigest("plan"), DomainID: domainID, SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: testDigest("population"), SourceRevision: 9},
		Documents: documents,
	}
}

func targetDocument(documentID, ownerID, domainID, projectionID string, revision uint64, fields []lexicaldocument.Field) lexicaldocument.Document {
	return lexicaldocument.Document{ID: documentID, ProjectionID: projectionID, OwnerKind: derivedmodel.EntityKindNode, OwnerID: ownerID, DomainID: domainID, SourceRevision: revision, Fields: fields}
}

func targetField(fieldID string, positions, offsets bool, revision uint64, values []lexicaldocument.AnalyzedValue) lexicaldocument.Field {
	var length uint32
	for _, value := range values {
		length += uint32(len(value.Tokens))
	}
	return lexicaldocument.Field{LexicalFieldID: fieldID, SourceFieldID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("source-"+fieldID)).String(), IndexAnalyzerVersionID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("index-"+fieldID)).String(), SearchAnalyzerVersionID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("search-"+fieldID)).String(), IndexAnalyzerCompatibilityFingerprint: testDigest("index-analyzer-" + fieldID), SearchAnalyzerCompatibilityFingerprint: testDigest("search-analyzer-" + fieldID), EmitPositions: positions, EmitOffsets: offsets, Length: length, Values: values}
}

func testFieldID() string { return "00000000-0000-4000-8000-000000000070" }

func testDigest(value string) string {
	digest := sha256.Sum256([]byte(value))
	return hex.EncodeToString(digest[:])
}

func findTermStatistic(t *testing.T, values []TermStatistics, term string) TermStatistics {
	t.Helper()
	for _, value := range values {
		if value.Term == term {
			return value
		}
	}
	t.Fatalf("term statistic %q was not found", term)
	return TermStatistics{}
}

func mutateDirectory(t *testing.T, payload []byte, entryIndex int, mutate func([]byte)) []byte {
	t.Helper()
	out := append([]byte(nil), payload...)
	footerOffset := len(out) - int(lexicalsegment.FooterBytes)
	directoryOffset := binary.LittleEndian.Uint64(out[footerOffset+16 : footerOffset+24])
	entryOffset := directoryOffset + uint64(entryIndex)*uint64(lexicalsegment.DirectoryEntryBytes)
	mutate(out[entryOffset : entryOffset+uint64(lexicalsegment.DirectoryEntryBytes)])
	digest := sha256.Sum256(out[:footerOffset])
	copy(out[footerOffset+32:], digest[:])
	return out
}

func mutateSectionPayload(t *testing.T, payload []byte, sectionID lexicalsegment.SectionID, mutate func([]byte)) []byte {
	t.Helper()
	out := append([]byte(nil), payload...)
	footerOffset := len(out) - int(lexicalsegment.FooterBytes)
	directoryOffset := binary.LittleEndian.Uint64(out[footerOffset+16 : footerOffset+24])
	sectionCount := int(binary.LittleEndian.Uint16(out[48:50]))
	for index := 0; index < sectionCount; index++ {
		entryOffset := directoryOffset + uint64(index)*uint64(lexicalsegment.DirectoryEntryBytes)
		entry := out[entryOffset : entryOffset+uint64(lexicalsegment.DirectoryEntryBytes)]
		if lexicalsegment.SectionID(binary.LittleEndian.Uint16(entry[0:2])) != sectionID {
			continue
		}
		sectionOffset := binary.LittleEndian.Uint64(entry[8:16])
		sectionLength := binary.LittleEndian.Uint64(entry[16:24])
		section := out[sectionOffset : sectionOffset+sectionLength]
		mutate(section)
		sectionDigest := sha256.Sum256(section)
		copy(entry[32:64], sectionDigest[:])
		wholeDigest := sha256.Sum256(out[:footerOffset])
		copy(out[footerOffset+32:], wholeDigest[:])
		return out
	}
	t.Fatalf("section %d was not found", sectionID)
	return nil
}

func mutateForwardSemantics(t *testing.T, payload []byte) []byte {
	t.Helper()
	out := append([]byte(nil), payload...)
	footerOffset := len(out) - int(lexicalsegment.FooterBytes)
	directoryOffset := binary.LittleEndian.Uint64(out[footerOffset+16 : footerOffset+24])
	sectionCount := int(binary.LittleEndian.Uint16(out[48:50]))
	for index := 0; index < sectionCount; index++ {
		entryOffset := directoryOffset + uint64(index)*uint64(lexicalsegment.DirectoryEntryBytes)
		entry := out[entryOffset : entryOffset+uint64(lexicalsegment.DirectoryEntryBytes)]
		if lexicalsegment.SectionID(binary.LittleEndian.Uint16(entry[0:2])) != lexicalsegment.SectionForwardInventory {
			continue
		}
		sectionOffset := binary.LittleEndian.Uint64(entry[8:16])
		sectionLength := binary.LittleEndian.Uint64(entry[16:24])
		values, err := lexicalcodec.DecodeForward(out[sectionOffset : sectionOffset+sectionLength])
		if err != nil {
			t.Fatal(err)
		}
		if len(values) == 0 || len(values[0].Terms) < 2 {
			t.Fatal("golden forward inventory cannot be mutated")
		}
		values[0].Terms[0].Frequency, values[0].Terms[1].Frequency = values[0].Terms[1].Frequency, values[0].Terms[0].Frequency
		encoded, err := lexicalcodec.EncodeForward(values)
		if err != nil {
			t.Fatal(err)
		}
		if uint64(len(encoded)) != sectionLength {
			t.Fatal("semantic mutation changed section length")
		}
		copy(out[sectionOffset:sectionOffset+sectionLength], encoded)
		sectionDigest := sha256.Sum256(encoded)
		copy(entry[32:64], sectionDigest[:])
		wholeDigest := sha256.Sum256(out[:footerOffset])
		copy(out[footerOffset+32:], wholeDigest[:])
		return out
	}
	t.Fatal("forward inventory directory entry was not found")
	return nil
}

func assertTargetGolden(t *testing.T, metadata Metadata) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "target_segment_v1.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		SchemaVersion   int               `json:"schema_version"`
		FormatMagic     string            `json:"format_magic"`
		FormatVersion   uint16            `json:"format_version"`
		SegmentID       string            `json:"segment_id"`
		IndexVersionID  string            `json:"index_version_id"`
		DomainID        string            `json:"domain_id"`
		Bytes           uint64            `json:"bytes"`
		SHA256          string            `json:"sha256"`
		PreFooterSHA256 string            `json:"pre_footer_sha256"`
		SectionSHA256   map[string]string `json:"section_sha256"`
		DocumentCount   uint64            `json:"document_count"`
		TermCount       uint64            `json:"term_count"`
		PostingCount    uint64            `json:"posting_count"`
		PositionCount   uint64            `json:"position_count"`
		OffsetCount     uint64            `json:"offset_count"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.SchemaVersion != 1 || fixture.FormatMagic != lexicalsegment.MagicString || fixture.FormatVersion != lexicalsegment.FormatVersion || fixture.SegmentID != targetBuildInput().SegmentID || fixture.IndexVersionID != targetBuildInput().IndexVersionID || fixture.DomainID != targetBuildInput().Binding.DomainID || fixture.Bytes != metadata.Bytes || fixture.SHA256 != metadata.SHA256 || fixture.PreFooterSHA256 != metadata.PreFooterSHA256 || fixture.DocumentCount != metadata.DocumentCount || fixture.TermCount != metadata.TermCount || fixture.PostingCount != metadata.PostingCount || fixture.PositionCount != metadata.PositionCount || fixture.OffsetCount != metadata.OffsetCount {
		t.Fatalf("target golden drifted: fixture=%+v metadata=%+v", fixture, metadata)
	}
	sectionIDs := map[string]lexicalsegment.SectionID{"DOCUMENTS": lexicalsegment.SectionDocuments, "FIELDS": lexicalsegment.SectionFields, "DICTIONARY": lexicalsegment.SectionDictionary, "POSTINGS": lexicalsegment.SectionPostings, "POSITIONS": lexicalsegment.SectionPositions, "OFFSETS": lexicalsegment.SectionOffsets, "FORWARD_INVENTORY": lexicalsegment.SectionForwardInventory, "STATISTICS": lexicalsegment.SectionStatistics}
	if len(fixture.SectionSHA256) != len(sectionIDs) {
		t.Fatalf("target golden section count = %d", len(fixture.SectionSHA256))
	}
	for name, id := range sectionIDs {
		if fixture.SectionSHA256[name] != metadata.SectionSHA256[id] {
			t.Fatalf("target golden section %s = %s, want %s", name, metadata.SectionSHA256[id], fixture.SectionSHA256[name])
		}
	}
}

func privateTempDir(t *testing.T) string {
	t.Helper()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	return directory
}
