package ranking

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	titleField = "11111111-1111-4111-8111-111111111111"
	bodyField  = "22222222-2222-4222-8222-222222222222"
	slugField  = "33333333-3333-4333-8333-333333333333"
	doc1       = "00000000-0000-4000-8000-000000000081"
	doc2       = "00000000-0000-4000-8000-000000000082"
	doc3       = "00000000-0000-4000-8000-000000000083"
)

func TestExactExpressionEvaluationAndPhraseBoundaries(t *testing.T) {
	corpus := targetCorpus(t, [][]lexicaldocument.Document{rankingDocuments(true)})
	all := []string{doc1, doc2, doc3}
	cases := []struct {
		name       string
		expression *Expression
		eligible   []string
		want       []string
	}{
		{"field", Field(titleField, Term("graph")), all, []string{doc2, doc1}},
		{"keyword", Keyword(slugField, "rfc-9110"), all, []string{doc1}},
		{"phrase", Field(titleField, Phrase("graph", "memory")), all, []string{doc2}},
		{"repeated-phrase", Field(bodyField, Phrase("graph", "graph")), all, []string{doc1}},
		{"boolean", And(Term("graph"), Not(Keyword(slugField, "draft"))), all, []string{doc1, doc3}},
		{"not-explicit-universe", Not(Term("storage")), []string{doc1, doc2}, []string{doc1}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			response, err := corpus.Search(SearchRequest{Expression: test.expression, EligibleDocumentIDs: test.eligible})
			if err != nil {
				t.Fatal(err)
			}
			got := make([]string, len(response.Results))
			for index, result := range response.Results {
				got[index] = result.DocumentID
			}
			if !reflect.DeepEqual(got, test.want) {
				t.Fatalf("documents = %v, want %v", got, test.want)
			}
		})
	}
	if _, err := corpus.Search(SearchRequest{Expression: Term("graph")}); !errors.Is(err, ErrEligibilityRequired) {
		t.Fatalf("missing universe error = %v", err)
	}
}

func TestBM25AndBM25FExactScores(t *testing.T) {
	corpus := targetCorpus(t, [][]lexicaldocument.Document{rankingDocuments(true)})
	all := []string{doc1, doc2, doc3}
	bm25, err := corpus.Search(SearchRequest{Expression: Term("graph"), EligibleDocumentIDs: all})
	if err != nil {
		t.Fatal(err)
	}
	if len(bm25.Results) != 3 || bm25.Results[0].DocumentID != doc1 {
		t.Fatalf("BM25 results = %+v", bm25.Results)
	}
	idf := math.Log(1 + 0.5/3.5)
	wantBM25 := idf * (3 * 2.2) / (3 + 1.2*(0.25+0.75*(5.0/4.0)))
	if math.Abs(bm25.Results[0].Score-wantBM25) > 1e-12 {
		t.Fatalf("BM25 score = %.16f, want %.16f", bm25.Results[0].Score, wantBM25)
	}
	b := 0.75
	bm25fConfig := indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25F, Fields: []indexmodel.LexicalFieldRanking{{LexicalFieldID: titleField, Weight: 2, B: &b}, {LexicalFieldID: bodyField, Weight: 1, B: &b}}}
	bm25f, err := corpus.Search(SearchRequest{Expression: Term("graph"), Ranking: bm25fConfig, EligibleDocumentIDs: all})
	if err != nil {
		t.Fatal(err)
	}
	weighted := 2.0/(0.25+0.75*(1.0/(4.0/3.0))) + 2.0/(0.25+0.75*(3.0/(5.0/3.0)))
	wantBM25F := idf * (2.2 * weighted) / (1.2 + weighted)
	if bm25f.Results[0].DocumentID != doc1 || math.Abs(bm25f.Results[0].Score-wantBM25F) > 1e-12 {
		t.Fatalf("BM25F result = %+v, want score %.16f", bm25f.Results[0], wantBM25F)
	}
}

func TestPhysicalSegmentationDoesNotChangeStatisticsOrScores(t *testing.T) {
	documents := rankingDocuments(true)
	single := targetCorpus(t, [][]lexicaldocument.Document{documents})
	split := targetCorpus(t, [][]lexicaldocument.Document{documents[:2], documents[2:]})
	if !reflect.DeepEqual(single.Statistics(), split.Statistics()) {
		t.Fatalf("split statistics drifted\nsingle=%+v\nsplit=%+v", single.Statistics(), split.Statistics())
	}
	request := SearchRequest{Expression: Or(Term("graph"), Term("memory")), EligibleDocumentIDs: []string{doc1, doc2, doc3}}
	left, err := single.Search(request)
	if err != nil {
		t.Fatal(err)
	}
	right, err := split.Search(request)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(left, right) {
		t.Fatalf("split scores drifted\nsingle=%+v\nsplit=%+v", left, right)
	}
}

func TestDAATGraphFirstAndLexicalFirstAreExhaustiveEquivalent(t *testing.T) {
	documents := rankingDocuments(true)
	corpora := []*Corpus{
		targetCorpus(t, [][]lexicaldocument.Document{documents}),
		targetCorpus(t, [][]lexicaldocument.Document{documents[:1], documents[1:2], documents[2:]}),
	}
	expression := Or(Field(titleField, Phrase("graph", "memory")), And(Term("graph"), Not(Keyword(slugField, "draft"))))
	for corpusIndex, corpus := range corpora {
		for _, eligible := range [][]string{{doc1, doc2, doc3}, {doc1, doc2}} {
			reference, err := corpus.Search(SearchRequest{Expression: expression, EligibleDocumentIDs: eligible, Strategy: SearchStrategyExhaustive})
			if err != nil {
				t.Fatal(err)
			}
			for _, strategy := range []SearchStrategy{SearchStrategyDAATGraphFirst, SearchStrategyDAATLexicalFirst, SearchStrategyDAATAuto} {
				got, err := corpus.Search(SearchRequest{Expression: expression, EligibleDocumentIDs: eligible, Strategy: strategy})
				if err != nil {
					t.Fatalf("corpus %d strategy %s: %v", corpusIndex, strategy, err)
				}
				if !reflect.DeepEqual(got.Results, reference.Results) {
					t.Fatalf("corpus %d strategy %s drifted\nreference=%+v\ngot=%+v", corpusIndex, strategy, reference.Results, got.Results)
				}
				if got.Strategy == SearchStrategyExhaustive || got.Work.PostingsDecoded == 0 || got.Work.DocumentsScored != uint64(len(got.Results)) {
					t.Fatalf("corpus %d strategy %s work = %+v resolved=%s", corpusIndex, strategy, got.Work, got.Strategy)
				}
			}
		}
	}
}

func TestSearchBudgetFailsClosedAtPostingsAndCandidates(t *testing.T) {
	corpus := targetCorpus(t, [][]lexicaldocument.Document{rankingDocuments(true)})
	eligible := []string{doc1, doc2, doc3}
	for _, test := range []struct {
		name     string
		budget   *SearchBudget
		resource string
		limit    uint64
	}{
		{name: "postings", budget: &SearchBudget{MaximumPostingsDecoded: 1}, resource: "postings decoded", limit: 1},
		{name: "candidates", budget: &SearchBudget{MaximumDocumentsExamined: 1}, resource: "documents examined", limit: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			response, err := corpus.Search(SearchRequest{Expression: Or(Term("graph"), Term("memory")), EligibleDocumentIDs: eligible, Strategy: SearchStrategyDAATLexicalFirst, Budget: test.budget})
			var limitErr *ResourceLimitError
			if !errors.As(err, &limitErr) || limitErr.Resource != test.resource || limitErr.Maximum != test.limit || limitErr.Used <= limitErr.Maximum {
				t.Fatalf("limit error = %#v (%v), work=%+v", limitErr, err, response.Work)
			}
		})
	}
}

func TestPhrasePreservesAnalyzedPositionGaps(t *testing.T) {
	document := rankingDocument(doc1, "00000000-0000-4000-8000-000000000091", 9, true, map[string][]string{titleField: {"graph", "memory"}, bodyField: {"other"}, slugField: {"slug"}})
	document.Fields[0].Values[0].Tokens[1].Position = 2
	corpus := targetCorpus(t, [][]lexicaldocument.Document{{document}})
	eligible := []string{doc1}
	adjacent, err := corpus.Search(SearchRequest{Expression: Field(titleField, Phrase("graph", "memory")), EligibleDocumentIDs: eligible})
	if err != nil {
		t.Fatal(err)
	}
	if len(adjacent.Results) != 0 {
		t.Fatalf("adjacent phrase crossed a position gap: %+v", adjacent.Results)
	}
	gapped, err := corpus.Search(SearchRequest{Expression: Field(titleField, PhraseAt([]string{"graph", "memory"}, []uint32{0, 2})), EligibleDocumentIDs: eligible, Strategy: SearchStrategyDAATGraphFirst})
	if err != nil {
		t.Fatal(err)
	}
	if len(gapped.Results) != 1 || gapped.Results[0].DocumentID != doc1 {
		t.Fatalf("gapped phrase results = %+v", gapped.Results)
	}
}

func TestCorpusCombinesCompatibleSegmentsAcrossSourceFences(t *testing.T) {
	documents := rankingDocuments(true)
	olderBinding := rankingBinding()
	olderBinding.SourceRevision = 8
	older := targetSnapshot(t, documents[:1], 41, olderBinding)
	newer := targetSnapshot(t, documents[1:], 42, rankingBinding())
	corpus, err := NewCorpus([]lexicaltarget.Snapshot{older, newer})
	if err != nil {
		t.Fatal(err)
	}
	if corpus.Binding().SourceRevision != 9 || corpus.Statistics().Binding.SourceRevision != 9 {
		t.Fatalf("aggregate binding = %+v", corpus.Binding())
	}
	response, err := corpus.Search(SearchRequest{Expression: Term("graph"), EligibleDocumentIDs: []string{doc1, doc2, doc3}})
	if err != nil || len(response.Results) != 3 {
		t.Fatalf("cross-fence response = %+v err=%v", response, err)
	}
}

func TestPhraseFailsClosedWithoutPositions(t *testing.T) {
	corpus := targetCorpus(t, [][]lexicaldocument.Document{rankingDocuments(false)})
	_, err := corpus.Search(SearchRequest{Expression: Field(titleField, Phrase("graph", "memory")), EligibleDocumentIDs: []string{doc1, doc2, doc3}})
	if !errors.Is(err, ErrPositionsUnavailable) {
		t.Fatalf("phrase error = %v", err)
	}
}

func TestExpressionAdmissionBoundsTermsPhrasesAndNodes(t *testing.T) {
	corpus := targetCorpus(t, [][]lexicaldocument.Document{rankingDocuments(true)})
	eligible := []string{doc1, doc2, doc3}
	if _, err := corpus.Search(SearchRequest{Expression: Term(strings.Repeat("x", MaximumTermBytes+1)), EligibleDocumentIDs: eligible}); !errors.Is(err, ErrInvalidExpression) {
		t.Fatalf("oversized term error = %v", err)
	}
	terms := make([]string, MaximumPhraseTerms+1)
	for index := range terms {
		terms[index] = "graph"
	}
	if _, err := corpus.Search(SearchRequest{Expression: Phrase(terms...), EligibleDocumentIDs: eligible}); !errors.Is(err, ErrInvalidExpression) {
		t.Fatalf("oversized phrase error = %v", err)
	}
	children := make([]*Expression, MaximumExpressionNodes+1)
	for index := range children {
		children[index] = Term("graph")
	}
	if _, err := corpus.Search(SearchRequest{Expression: Or(children...), EligibleDocumentIDs: eligible}); !errors.Is(err, ErrInvalidExpression) {
		t.Fatalf("oversized expression error = %v", err)
	}
}

func TestSearchContextHonorsCancellation(t *testing.T) {
	corpus := targetCorpus(t, [][]lexicaldocument.Document{rankingDocuments(true)})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := corpus.SearchContext(ctx, SearchRequest{Expression: Term("graph"), EligibleDocumentIDs: []string{doc1, doc2, doc3}})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error = %v", err)
	}
}

func TestCorpusRejectsMixedPopulation(t *testing.T) {
	documents := rankingDocuments(true)
	first := targetSnapshot(t, documents[:2], 1, rankingBinding())
	mixed := rankingBinding()
	mixed.SecurityPopulationVersionID = "00000000-0000-4000-8000-000000000112"
	second := targetSnapshot(t, documents[2:], 2, mixed)
	if _, err := NewCorpus([]lexicaltarget.Snapshot{first, second}); !errors.Is(err, ErrIncompatibleCorpus) {
		t.Fatalf("mixed corpus error = %v", err)
	}
}

func targetCorpus(t testing.TB, groups [][]lexicaldocument.Document) *Corpus {
	t.Helper()
	snapshots := make([]lexicaltarget.Snapshot, len(groups))
	for index, documents := range groups {
		snapshots[index] = targetSnapshot(t, documents, index+1, rankingBinding())
	}
	corpus, err := NewCorpus(snapshots)
	if err != nil {
		t.Fatal(err)
	}
	return corpus
}

func targetSnapshot(t testing.TB, documents []lexicaldocument.Document, ordinal int, binding lexicaltarget.Binding) lexicaltarget.Snapshot {
	t.Helper()
	directory := t.TempDir()
	if err := os.Chmod(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	segmentID := uuid.NewSHA1(uuid.NameSpaceURL, []byte{byte(ordinal)}).String()
	input := lexicaltarget.BuildInput{SegmentID: segmentID, IndexVersionID: "00000000-0000-4000-8000-000000000050", Binding: binding, Documents: documents}
	path := filepath.Join(directory, "segment.mycllex")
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

func rankingDocuments(positions bool) []lexicaldocument.Document {
	return []lexicaldocument.Document{
		rankingDocument(doc1, "00000000-0000-4000-8000-000000000091", 8, positions, map[string][]string{titleField: {"graph"}, bodyField: {"memory", "graph", "graph"}, slugField: {"rfc-9110"}}),
		rankingDocument(doc2, "00000000-0000-4000-8000-000000000092", 9, positions, map[string][]string{titleField: {"graph", "memory"}, bodyField: {"storage"}, slugField: {"draft"}}),
		rankingDocument(doc3, "00000000-0000-4000-8000-000000000093", 9, positions, map[string][]string{titleField: {"other"}, bodyField: {"graph"}, slugField: {"archive"}}),
	}
}

func rankingDocument(documentID, ownerID string, revision uint64, positions bool, fields map[string][]string) lexicaldocument.Document {
	fieldIDs := []string{titleField, bodyField, slugField}
	document := lexicaldocument.Document{ID: documentID, ProjectionID: "00000000-0000-4000-8000-000000000060", OwnerKind: derivedmodel.EntityKindNode, OwnerID: ownerID, DomainID: "00000000-0000-4000-8000-000000000010", SourceRevision: revision}
	for _, fieldID := range fieldIDs {
		terms := fields[fieldID]
		tokens := make([]lexicalanalyzer.PipelineToken, len(terms))
		for index, term := range terms {
			tokens[index] = lexicalanalyzer.PipelineToken{Term: term, Position: uint32(index), PositionIncrement: 1, StartByte: uint32(index * 8), EndByte: uint32(index*8 + len(term))}
		}
		document.Fields = append(document.Fields, lexicaldocument.Field{LexicalFieldID: fieldID, SourceFieldID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("source-"+fieldID)).String(), IndexAnalyzerVersionID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("index-"+fieldID)).String(), SearchAnalyzerVersionID: uuid.NewSHA1(uuid.NameSpaceURL, []byte("search-"+fieldID)).String(), IndexAnalyzerCompatibilityFingerprint: rankingDigest("index-" + fieldID), SearchAnalyzerCompatibilityFingerprint: rankingDigest("search-" + fieldID), EmitPositions: positions, EmitOffsets: true, Length: uint32(len(tokens)), Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: revision, Tokens: tokens}}})
	}
	return document
}

func rankingBinding() lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: rankingDigest("index"), DocumentPlanFingerprint: rankingDigest("plan"), DomainID: "00000000-0000-4000-8000-000000000010", SecurityPopulationID: "00000000-0000-4000-8000-000000000110", SecurityPopulationVersionID: "00000000-0000-4000-8000-000000000111", MembershipPolicyFingerprint: rankingDigest("population"), SourceRevision: 9}
}

func rankingDigest(seed string) string {
	return fmtDigest(seed)
}

func fmtDigest(seed string) string {
	digest := uuid.NewSHA1(uuid.NameSpaceOID, []byte(seed))
	return fmt.Sprintf("%x%x", digest[:], digest[:])
}
