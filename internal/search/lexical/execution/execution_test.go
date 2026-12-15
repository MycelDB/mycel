package execution

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicalranking "github.com/myceldb/mycel/internal/search/lexical/ranking"
	lexicalreadview "github.com/myceldb/mycel/internal/search/lexical/readview"
)

type staticResolver map[analyzercatalog.VersionID]lexicalanalyzer.CompiledVersion

func (r staticResolver) ResolveAnalyzerVersion(_ context.Context, id analyzercatalog.VersionID) (lexicalanalyzer.CompiledVersion, error) {
	value, ok := r[id]
	if !ok {
		return lexicalanalyzer.CompiledVersion{}, errors.New("missing")
	}
	return value, nil
}

func TestBindUsesPinnedAnalyzerAndPreservesPhrasePositionGaps(t *testing.T) {
	versionID := analyzercatalog.VersionID(uuid.NewString())
	pipeline := analyzercatalog.Pipeline{
		Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"},
		TokenFilters: []analyzercatalog.Component{
			{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"},
			{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "stop", Parameters: map[string]catalogmodel.ParameterValue{"words": {Kind: catalogmodel.ParameterStringList, StringList: []string{"and"}}}},
		},
		EmitPositions: true, EmitOffsets: true, OffsetUnit: lexicalanalyzer.OffsetUnitUTF8Bytes,
	}
	compiled, err := lexicalanalyzer.CompileVersion(analyzercatalog.Version{
		ID: versionID, AnalyzerID: analyzercatalog.ID(uuid.NewString()), StructuralFingerprint: "structure",
		IndexPipeline: pipeline, SearchPipeline: pipeline, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	})
	if err != nil {
		t.Fatal(err)
	}
	fieldID := uuid.NewString()
	binding := lexicalreadview.AnalyzerBinding{
		LexicalFieldID: fieldID, SourceFieldID: uuid.NewString(), IndexAnalyzerVersionID: string(versionID), SearchAnalyzerVersionID: string(versionID),
		IndexAnalyzerCompatibilityFingerprint: compiled.CompatibilityFingerprint, SearchAnalyzerCompatibilityFingerprint: compiled.CompatibilityFingerprint,
		EmitPositions: true, EmitOffsets: true,
	}
	bound, work, err := Bind(context.Background(), []lexicalreadview.AnalyzerBinding{binding}, staticResolver{versionID: compiled}, Field(fieldID, Phrase("Graph and Memory")))
	if err != nil {
		t.Fatal(err)
	}
	if bound.Kind != lexicalranking.ExpressionField || len(bound.Children) != 1 || bound.Children[0].Kind != lexicalranking.ExpressionPhrase {
		t.Fatalf("bound expression = %+v", bound)
	}
	phrase := bound.Children[0]
	if len(phrase.Terms) != 2 || phrase.Terms[0] != "graph" || phrase.Terms[1] != "memory" || len(phrase.Positions) != 2 || phrase.Positions[0] != 0 || phrase.Positions[1] != 2 {
		t.Fatalf("bound phrase = %+v", phrase)
	}
	if work.AnalyzerInvocations != 1 || work.SourceBytesAnalyzed != uint64(len("Graph and Memory")) || work.TokensProduced != 2 {
		t.Fatalf("binding work = %+v", work)
	}
}

func TestBindRejectsAnalyzerCompatibilityDriftAndKeywordExpansion(t *testing.T) {
	versionID := analyzercatalog.VersionID(uuid.NewString())
	pipeline := analyzercatalog.Pipeline{Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"}, EmitPositions: true}
	compiled, err := lexicalanalyzer.CompileVersion(analyzercatalog.Version{ID: versionID, AnalyzerID: analyzercatalog.ID(uuid.NewString()), StructuralFingerprint: "structure", IndexPipeline: pipeline, SearchPipeline: pipeline, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady})
	if err != nil {
		t.Fatal(err)
	}
	fieldID := uuid.NewString()
	binding := lexicalreadview.AnalyzerBinding{LexicalFieldID: fieldID, SourceFieldID: uuid.NewString(), IndexAnalyzerVersionID: string(versionID), SearchAnalyzerVersionID: string(versionID), IndexAnalyzerCompatibilityFingerprint: compiled.CompatibilityFingerprint, SearchAnalyzerCompatibilityFingerprint: compiled.CompatibilityFingerprint, EmitPositions: true}
	resolver := staticResolver{versionID: compiled}
	if _, _, err := Bind(context.Background(), []lexicalreadview.AnalyzerBinding{binding}, resolver, Keyword(fieldID, "two tokens")); !errors.Is(err, ErrInvalidExpression) {
		t.Fatalf("keyword expansion error = %v", err)
	}
	binding.SearchAnalyzerCompatibilityFingerprint = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	if _, _, err := Bind(context.Background(), []lexicalreadview.AnalyzerBinding{binding}, resolver, Term("graph")); !errors.Is(err, ErrAnalyzerIncompatible) {
		t.Fatalf("compatibility error = %v", err)
	}
}
