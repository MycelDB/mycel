package readview

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicaltarget "github.com/myceldb/mycel/internal/search/lexical/target"
)

const (
	readViewIndex      = "00000000-0000-4000-8000-000000000050"
	readViewGeneration = "00000000-0000-4000-8000-000000000051"
	readViewDomain     = "00000000-0000-4000-8000-000000000010"
	readViewPopulation = "00000000-0000-4000-8000-000000000110"
	readViewPopVersion = "00000000-0000-4000-8000-000000000111"
	readViewProjection = "00000000-0000-4000-8000-000000000060"
	readViewField      = "00000000-0000-4000-8000-000000000070"
)

func TestSnapshotCompleteReadViewCombinesBaseDeltaAndQueryLocalCatchup(t *testing.T) {
	base := readViewSnapshot(t, 1, readViewDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "graph"))
	delta := readViewSnapshot(t, 2, readViewDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 2, "graph"))
	catchup := readViewSnapshot(t, 3, readViewDocument("00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000093", 3, "graph"))
	releases, rechecks := 0, 0
	view, err := Acquire(context.Background(), Input{
		Base:                 &Source{GenerationID: readViewGeneration, IndexVersionID: readViewIndex, ContentDigest: readViewDigest("content"), Binding: readViewBinding(1), Snapshots: []lexicaltarget.Snapshot{base}, Release: func() error { releases++; return nil }},
		SearchableDelta:      []lexicaltarget.Snapshot{delta},
		Catchup:              []lexicaltarget.Snapshot{catchup},
		Revisions:            Revisions{Requested: 3, Served: 3, BaseIndexed: 1, Durable: 2, Searchable: 2, Visible: 3, Statistics: 3, HistoricalFrom: 1},
		Security:             readViewSecurity(PopulationHomogeneous),
		Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyAuto},
		Proof:                CoverageProof{CompleteThrough: 3, QueryLocalDocuments: 1, LexicalSourceBytes: 128},
		RecheckAuthorization: func(context.Context, SecurityContext) error { rechecks++; return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	response, err := view.Search(context.Background(), SearchRequest{Expression: lexicalranking.Term("graph"), Limit: 10, Strategy: lexicalranking.SearchStrategyExhaustive})
	if err != nil {
		t.Fatal(err)
	}
	optimized, err := view.Search(context.Background(), SearchRequest{Expression: lexicalranking.Term("graph"), Limit: 10, Strategy: lexicalranking.SearchStrategyDAATGraphFirst})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 3 || response.Evidence.Revisions.Searchable != 2 || response.Evidence.Revisions.Statistics != 3 || response.Evidence.Policy.Accuracy != retrievalmodel.AccuracyExact {
		t.Fatalf("response=%+v", response)
	}
	if fmt.Sprint(optimized.Results) != fmt.Sprint(response.Results) || optimized.Work.PostingsDecoded != 3 {
		t.Fatalf("optimized response drifted: exhaustive=%+v optimized=%+v", response, optimized)
	}
	if rechecks != 6 {
		t.Fatalf("authorization rechecks=%d", rechecks)
	}
	if err := view.Close(); err != nil {
		t.Fatal(err)
	}
	if releases != 1 {
		t.Fatalf("generation releases=%d", releases)
	}
}

func TestIndexOnlyAppliesVisibleOrdinarySuppressionWithoutCatchup(t *testing.T) {
	documentID := "00000000-0000-4000-8000-000000000001"
	base := readViewSnapshot(t, 1, readViewDocument(documentID, "00000000-0000-4000-8000-000000000091", 1, "obsolete"))
	view, err := Acquire(context.Background(), Input{
		Base:                 &Source{GenerationID: readViewGeneration, IndexVersionID: readViewIndex, ContentDigest: readViewDigest("content"), Binding: readViewBinding(1), Snapshots: []lexicaltarget.Snapshot{base}, Release: func() error { return nil }},
		OrdinaryDeletions:    lexicalmerge.DeletionOverlay{documentID: 2},
		Revisions:            Revisions{Requested: 2, Served: 2, BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 2, Statistics: 1, HistoricalFrom: 1},
		Security:             readViewSecurity(PopulationHomogeneous),
		Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageIndexOnly},
		RecheckAuthorization: func(context.Context, SecurityContext) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	response, err := view.Search(context.Background(), SearchRequest{Expression: lexicalranking.Term("obsolete"), Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 0 || response.Evidence.Revisions.Statistics != 1 {
		t.Fatalf("response=%+v", response)
	}
}

func TestCurrentSecurityInvalidationOverridesHistoricalVisibility(t *testing.T) {
	documentID := "00000000-0000-4000-8000-000000000001"
	base := readViewSnapshot(t, 1, readViewDocument(documentID, "00000000-0000-4000-8000-000000000091", 1, "secret"))
	security := readViewSecurity(PopulationHomogeneous)
	security.InvalidatedDocumentIDs = []string{documentID}
	view, err := Acquire(context.Background(), Input{
		Base:                 &Source{GenerationID: readViewGeneration, IndexVersionID: readViewIndex, ContentDigest: readViewDigest("content"), Binding: readViewBinding(1), Snapshots: []lexicaltarget.Snapshot{base}, Release: func() error { return nil }},
		Revisions:            Revisions{Requested: 1, Served: 1, BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1, Statistics: 1, HistoricalFrom: 1},
		Security:             security,
		Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete},
		Proof:                CoverageProof{CompleteThrough: 1},
		RecheckAuthorization: func(context.Context, SecurityContext) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	response, err := view.Search(context.Background(), SearchRequest{Expression: lexicalranking.Term("secret"), Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(response.Results) != 0 {
		t.Fatalf("security-invalidated result returned: %+v", response.Results)
	}
}

func TestMixedPopulationRequiresAuthorizedFullFallback(t *testing.T) {
	fallback := readViewSnapshot(t, 1, readViewDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "authorized"))
	security := readViewSecurity(PopulationMixed)
	view, err := Acquire(context.Background(), Input{
		Catchup:              []lexicaltarget.Snapshot{fallback},
		Revisions:            Revisions{Requested: 1, Served: 1, Visible: 1, Statistics: 1},
		Security:             security,
		Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, PartialResults: retrievalmodel.PartialResultsDisallow},
		Proof:                CoverageProof{CompleteThrough: 1, FallbackDocuments: 1, LexicalSourceBytes: 64},
		RecheckAuthorization: func(context.Context, SecurityContext) error { return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Close()
	response, err := view.Search(context.Background(), SearchRequest{Expression: lexicalranking.Term("authorized"), Limit: 1})
	if err != nil || len(response.Results) != 1 {
		t.Fatalf("response=%+v err=%v", response, err)
	}

	base := Source{GenerationID: readViewGeneration, IndexVersionID: readViewIndex, ContentDigest: readViewDigest("content"), Binding: readViewBinding(1), Snapshots: []lexicaltarget.Snapshot{fallback}, Release: func() error { return nil }}
	_, err = Acquire(context.Background(), Input{
		Base:                 &base,
		Revisions:            Revisions{Requested: 1, Served: 1, BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1, Statistics: 1},
		Security:             security,
		Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete},
		Proof:                CoverageProof{CompleteThrough: 1, FallbackDocuments: 1},
		RecheckAuthorization: func(context.Context, SecurityContext) error { return nil },
	})
	if !errors.Is(err, ErrSecurityPopulation) {
		t.Fatalf("shared mixed-population generation error=%v", err)
	}
}

func TestCoverageBudgetsReportTheExactExceededLimit(t *testing.T) {
	baseSnapshot := readViewSnapshot(t, 1, readViewDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "base"))
	catchupOne := readViewSnapshot(t, 3, readViewDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 3, "new"))
	catchupTwo := readViewSnapshot(t, 3,
		readViewDocument("00000000-0000-4000-8000-000000000002", "00000000-0000-4000-8000-000000000092", 3, "new"),
		readViewDocument("00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000093", 3, "other"),
	)
	baseInput := func() Input {
		return Input{
			Base:                 &Source{GenerationID: readViewGeneration, IndexVersionID: readViewIndex, ContentDigest: readViewDigest("content"), Binding: readViewBinding(1), Snapshots: []lexicaltarget.Snapshot{baseSnapshot}, Release: func() error { return nil }},
			Catchup:              []lexicaltarget.Snapshot{catchupOne},
			Revisions:            Revisions{Requested: 3, Served: 3, BaseIndexed: 1, Durable: 1, Searchable: 2, Visible: 3, Statistics: 3, HistoricalFrom: 1},
			Security:             readViewSecurity(PopulationHomogeneous),
			Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete},
			Proof:                CoverageProof{CompleteThrough: 3, QueryLocalDocuments: 1, LexicalSourceBytes: 1},
			RecheckAuthorization: func(context.Context, SecurityContext) error { return nil },
		}
	}
	cases := []struct {
		name  string
		limit Limit
		edit  func(*Input)
	}{
		{name: "pending revisions", limit: LimitPendingRevisionSpan, edit: func(input *Input) {
			input.Revisions.Searchable = 1
			input.Policy.CoverageBudget = &retrievalmodel.CoverageBudget{MaximumPendingRevisionSpan: 1}
		}},
		{name: "query local documents", limit: LimitQueryLocalLexicalDocuments, edit: func(input *Input) {
			input.Catchup = []lexicaltarget.Snapshot{catchupTwo}
			input.Proof.QueryLocalDocuments = 2
			input.Policy.CoverageBudget = &retrievalmodel.CoverageBudget{MaximumQueryLocalLexicalDocuments: 1}
		}},
		{name: "source bytes", limit: LimitLexicalSourceBytes, edit: func(input *Input) {
			input.Proof.LexicalSourceBytes = 65
			input.Policy.CoverageBudget = &retrievalmodel.CoverageBudget{MaximumLexicalSourceBytes: 64}
		}},
		{name: "fallback documents", limit: LimitLexicalFallbackDocuments, edit: func(input *Input) {
			input.Base = nil
			input.Catchup = []lexicaltarget.Snapshot{catchupTwo}
			input.Revisions = Revisions{Requested: 3, Served: 3, Visible: 3, Statistics: 3}
			input.Security = readViewSecurity(PopulationMixed)
			input.Proof = CoverageProof{CompleteThrough: 3, FallbackDocuments: 2, LexicalSourceBytes: 1}
			input.Policy.CoverageBudget = &retrievalmodel.CoverageBudget{MaximumLexicalFallbackDocuments: 1}
		}},
		{name: "working memory", limit: LimitWorkingMemoryBytes, edit: func(input *Input) {
			input.Policy.CoverageBudget = &retrievalmodel.CoverageBudget{MaximumWorkingMemoryBytes: 1}
		}},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			input := baseInput()
			test.edit(&input)
			_, err := Acquire(context.Background(), input)
			var limitErr *LimitError
			if !errors.As(err, &limitErr) || limitErr.Limit != test.limit {
				t.Fatalf("limit error=%v", err)
			}
		})
	}
}

func TestCoverageLimitsExpiryAndAuthorizationRaceFailClosed(t *testing.T) {
	base := readViewSnapshot(t, 1, readViewDocument("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000091", 1, "graph"))
	input := Input{
		Base:                 &Source{GenerationID: readViewGeneration, IndexVersionID: readViewIndex, ContentDigest: readViewDigest("content"), Binding: readViewBinding(1), Snapshots: []lexicaltarget.Snapshot{base}, Release: func() error { return nil }},
		Revisions:            Revisions{Requested: 2, Served: 2, BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 2, Statistics: 2, HistoricalFrom: 1},
		Security:             readViewSecurity(PopulationHomogeneous),
		Policy:               retrievalmodel.RetrievalPolicy{Coverage: retrievalmodel.CoverageSnapshotComplete, CoverageBudget: &retrievalmodel.CoverageBudget{MaximumPendingRevisionSpan: 1}},
		Proof:                CoverageProof{CompleteThrough: 2, QueryLocalDocuments: 1},
		RecheckAuthorization: func(context.Context, SecurityContext) error { return nil },
	}
	_, err := Acquire(context.Background(), input)
	if !errors.Is(err, ErrCoverageUnavailable) && !errors.Is(err, ErrIncompatible) {
		t.Fatalf("missing catch-up error=%v", err)
	}

	input.Revisions.HistoricalFrom = 3
	_, err = Acquire(context.Background(), input)
	if !errors.Is(err, ErrSnapshotExpired) {
		t.Fatalf("snapshot expiry error=%v", err)
	}

	releases, calls := 0, 0
	input.Revisions = Revisions{Requested: 1, Served: 1, BaseIndexed: 1, Durable: 1, Searchable: 1, Visible: 1, Statistics: 1, HistoricalFrom: 1}
	input.Proof = CoverageProof{CompleteThrough: 1}
	input.Base.Release = func() error { releases++; return nil }
	input.RecheckAuthorization = func(context.Context, SecurityContext) error {
		calls++
		if calls == 2 {
			return errors.New("changed")
		}
		return nil
	}
	_, err = Acquire(context.Background(), input)
	if !errors.Is(err, ErrAuthorizationChanged) || releases != 1 {
		t.Fatalf("authorization race error=%v releases=%d", err, releases)
	}
}

func readViewSnapshot(t *testing.T, revision uint64, documents ...lexicaldocument.Document) lexicaltarget.Snapshot {
	t.Helper()
	binding := readViewBinding(revision)
	payload, metadata, err := lexicaltarget.BuildBytes(context.Background(), lexicaltarget.BuildInput{
		SegmentID:      uuid.NewSHA1(uuid.NameSpaceURL, []byte(fmt.Sprintf("segment-%d", revision))).String(),
		IndexVersionID: readViewIndex,
		Binding:        binding,
		Documents:      documents,
	})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := lexicaltarget.OpenBytes(payload, lexicaltarget.OpenOptions{ExpectedSHA256: metadata.SHA256, ExpectedBinding: &binding})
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

func readViewDocument(documentID, ownerID string, revision uint64, terms ...string) lexicaldocument.Document {
	tokens := make([]lexicalanalyzer.PipelineToken, len(terms))
	for index, term := range terms {
		tokens[index] = lexicalanalyzer.PipelineToken{Term: term, Position: uint32(index), PositionIncrement: 1, StartByte: uint32(index * 8), EndByte: uint32(index*8 + len(term))}
	}
	return lexicaldocument.Document{
		ID: documentID, ProjectionID: readViewProjection, OwnerKind: derivedmodel.EntityKindNode, OwnerID: ownerID, DomainID: readViewDomain, SourceRevision: revision,
		Fields: []lexicaldocument.Field{{LexicalFieldID: readViewField, SourceFieldID: "00000000-0000-4000-8000-000000000071", IndexAnalyzerVersionID: "00000000-0000-4000-8000-000000000072", SearchAnalyzerVersionID: "00000000-0000-4000-8000-000000000073", IndexAnalyzerCompatibilityFingerprint: readViewDigest("index-analyzer"), SearchAnalyzerCompatibilityFingerprint: readViewDigest("search-analyzer"), EmitPositions: true, EmitOffsets: true, Length: uint32(len(tokens)), Values: []lexicaldocument.AnalyzedValue{{Ordinal: 0, SourceRevision: revision, Tokens: tokens}}}},
	}
}

func readViewBinding(revision uint64) lexicaltarget.Binding {
	return lexicaltarget.Binding{IndexStructuralFingerprint: readViewDigest("index"), DocumentPlanFingerprint: readViewDigest("plan"), DomainID: readViewDomain, SecurityPopulationID: readViewPopulation, SecurityPopulationVersionID: readViewPopVersion, MembershipPolicyFingerprint: readViewDigest("population"), SourceRevision: revision}
}

func readViewSecurity(mode PopulationMode) SecurityContext {
	return SecurityContext{PrincipalID: "principal-1", AuthorizationRevision: []byte("authorization-1"), PopulationMode: mode, SecurityPopulationID: readViewPopulation, SecurityPopulationVersionID: readViewPopVersion, MembershipPolicyFingerprint: readViewDigest("population"), Authorized: true}
}

func readViewDigest(seed string) string {
	value := sha256.Sum256([]byte(seed))
	return fmt.Sprintf("%x", value[:])
}
