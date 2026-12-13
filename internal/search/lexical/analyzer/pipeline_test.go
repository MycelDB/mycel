package analyzer

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
)

func TestCompiledStandardPipelineNormalizesUnicodeAndPreservesSourceByteOffsets(t *testing.T) {
	pipeline := mustCompilePipeline(t, analyzercatalog.Pipeline{
		Tokenizer:     component(analyzercatalog.ComponentTokenizer, "standard", nil),
		TokenFilters:  []analyzercatalog.Component{component(analyzercatalog.ComponentTokenFilter, "lowercase", nil)},
		EmitPositions: true,
		EmitOffsets:   true,
		OffsetUnit:    OffsetUnitUTF8Bytes,
	})
	tokens, err := pipeline.Analyze("Cafe\u0301 世界")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pipelineTerms(tokens), []string{"café", "世界"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("terms = %v, want %v", got, want)
	}
	if tokens[0].Position != 0 || tokens[0].PositionIncrement != 1 || tokens[0].StartByte != 0 || tokens[0].EndByte != 6 {
		t.Fatalf("first token = %+v", tokens[0])
	}
	if tokens[1].Position != 1 || tokens[1].PositionIncrement != 1 || tokens[1].StartByte != 7 || tokens[1].EndByte != 13 {
		t.Fatalf("second token = %+v", tokens[1])
	}
}

func TestCompiledKeywordAndLanguagePipelines(t *testing.T) {
	keyword := mustCompilePipeline(t, analyzercatalog.Pipeline{
		Tokenizer:     component(analyzercatalog.ComponentTokenizer, "keyword", nil),
		TokenFilters:  []analyzercatalog.Component{component(analyzercatalog.ComponentTokenFilter, "lowercase", nil)},
		EmitPositions: true,
		EmitOffsets:   true,
		OffsetUnit:    OffsetUnitUTF8Bytes,
	})
	keywordTokens, err := keyword.Analyze("RFC-9110 Draft")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pipelineTerms(keywordTokens), []string{"rfc-9110 draft"}; !reflect.DeepEqual(got, want) || keywordTokens[0].EndByte != 14 {
		t.Fatalf("keyword tokens = %+v", keywordTokens)
	}

	english := mustCompilePipeline(t, languagePipeline("english"))
	englishTokens, err := english.Analyze("The runners running graphs")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pipelineTerms(englishTokens), []string{"runner", "run", "graph"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("english terms = %v, want %v", got, want)
	}
	if englishTokens[0].Position != 1 || englishTokens[0].PositionIncrement != 2 {
		t.Fatalf("english stop-word position gap was not preserved: %+v", englishTokens)
	}

	french := mustCompilePipeline(t, languagePipeline("french"))
	frenchTokens, err := french.Analyze("Les mémoires et organisations")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pipelineTerms(frenchTokens), []string{"mémoire", "organis"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("french terms = %v, want %v", got, want)
	}
	if frenchTokens[0].Position != 1 || frenchTokens[1].Position != 3 {
		t.Fatalf("french positions = %+v", frenchTokens)
	}
}

func TestCompiledTechnicalPipelinePreservesWholeIdentifierAndConstituents(t *testing.T) {
	pipeline := mustCompilePipeline(t, analyzercatalog.Pipeline{
		Tokenizer:     component(analyzercatalog.ComponentTokenizer, "technical", nil),
		TokenFilters:  []analyzercatalog.Component{component(analyzercatalog.ComponentTokenFilter, "lowercase", nil)},
		EmitPositions: true,
		EmitOffsets:   true,
		OffsetUnit:    OffsetUnitUTF8Bytes,
	})
	tokens, err := pipeline.Analyze("MycelDB.HTTPServer_v2")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pipelineTerms(tokens), []string{"myceldb.httpserver_v2", "mycel", "db", "http", "server", "v2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("technical terms = %v, want %v", got, want)
	}
	positions := make([]uint32, len(tokens))
	for index, token := range tokens {
		positions[index] = token.Position
		if token.StartByte >= token.EndByte {
			t.Fatalf("token has invalid offsets: %+v", token)
		}
	}
	if want := []uint32{0, 0, 1, 2, 3, 4}; !reflect.DeepEqual(positions, want) || !tokens[0].Original {
		t.Fatalf("technical positions/original = %v/%t, want %v/true", positions, tokens[0].Original, want)
	}
}

func TestCompiledCharacterFiltersAndMalformedParameters(t *testing.T) {
	pipeline := mustCompilePipeline(t, analyzercatalog.Pipeline{
		CharacterFilters: []analyzercatalog.Component{
			component(analyzercatalog.ComponentCharacterFilter, "html_strip", nil),
			component(analyzercatalog.ComponentCharacterFilter, "mapping", map[string]catalogmodel.ParameterValue{
				"mappings": {Kind: catalogmodel.ParameterStringList, StringList: []string{"C++=>cpp"}},
			}),
		},
		Tokenizer:     component(analyzercatalog.ComponentTokenizer, "standard", nil),
		TokenFilters:  []analyzercatalog.Component{component(analyzercatalog.ComponentTokenFilter, "lowercase", nil)},
		EmitPositions: true,
		EmitOffsets:   true,
		OffsetUnit:    OffsetUnitUTF8Bytes,
	})
	tokens, err := pipeline.Analyze("<b>C++</b> &amp; Rust")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := pipelineTerms(tokens), []string{"cpp", "rust"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("filtered terms = %v, want %v", got, want)
	}

	invalid := analyzercatalog.Pipeline{
		Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", map[string]catalogmodel.ParameterValue{
			"provider_code": {Kind: catalogmodel.ParameterString, String: "unsafe"},
		}),
	}
	if _, err := CompilePipeline(invalid); err == nil {
		t.Fatal("CompilePipeline() accepted tokenizer parameters")
	}
	invalid = analyzercatalog.Pipeline{
		Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", nil),
		TokenFilters: []analyzercatalog.Component{component(analyzercatalog.ComponentTokenFilter, "stemmer", map[string]catalogmodel.ParameterValue{
			"language": {Kind: catalogmodel.ParameterString, String: "multilingual"},
		})},
	}
	if _, err := CompilePipeline(invalid); err == nil {
		t.Fatal("CompilePipeline() accepted an unsupported stemmer language")
	}
}

func TestAnalyzerAdmissionBoundsFailBeforeUnboundedExpansion(t *testing.T) {
	standard := mustCompilePipeline(t, analyzercatalog.Pipeline{Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", nil)})
	if _, err := standard.Analyze(strings.Repeat("a", MaximumAnalyzerMappedRunes+1)); err == nil {
		t.Fatal("Analyze() accepted a source above the mapped-rune admission bound")
	}

	mapping := mustCompilePipeline(t, analyzercatalog.Pipeline{
		CharacterFilters: []analyzercatalog.Component{component(analyzercatalog.ComponentCharacterFilter, "mapping", map[string]catalogmodel.ParameterValue{
			"mappings": {Kind: catalogmodel.ParameterStringList, StringList: []string{"x=>xx"}},
		})},
		Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", nil),
	})
	if _, err := mapping.Analyze(strings.Repeat("x", MaximumAnalyzerMappedRunes)); err == nil {
		t.Fatal("Analyze() accepted mapping expansion above the mapped-rune admission bound")
	}

	entries := make([]string, maximumMappings)
	for index := range entries {
		entries[index] = fmt.Sprintf("x%04d=>z", index)
	}
	comparisonBound := mustCompilePipeline(t, analyzercatalog.Pipeline{
		CharacterFilters: []analyzercatalog.Component{component(analyzercatalog.ComponentCharacterFilter, "mapping", map[string]catalogmodel.ParameterValue{
			"mappings": {Kind: catalogmodel.ParameterStringList, StringList: entries},
		})},
		Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", nil),
	})
	if _, err := comparisonBound.Analyze(strings.Repeat("xy", MaximumAnalyzerMappingComparisons/2048+4)); err == nil {
		t.Fatal("Analyze() accepted mapping work above the comparison bound")
	}

	keyword := mustCompilePipeline(t, analyzercatalog.Pipeline{Tokenizer: component(analyzercatalog.ComponentTokenizer, "keyword", nil)})
	if _, err := keyword.Analyze(strings.Repeat("k", 32<<10+1)); err == nil {
		t.Fatal("Analyze() accepted a keyword above the normalized-term bound")
	}

	word := strings.Repeat("w", 32<<10)
	words := make([]string, MaximumAnalyzerStopWordBytes/len(word)+1)
	for index := range words {
		words[index] = word
	}
	if _, err := CompilePipeline(analyzercatalog.Pipeline{
		Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", nil),
		TokenFilters: []analyzercatalog.Component{component(analyzercatalog.ComponentTokenFilter, "stop", map[string]catalogmodel.ParameterValue{
			"words": {Kind: catalogmodel.ParameterStringList, StringList: words},
		})},
	}); err == nil {
		t.Fatal("CompilePipeline() accepted stop-word parameters above the aggregate byte bound")
	}
}

func TestCompiledVersionCompatibilityFingerprintIsDeterministic(t *testing.T) {
	pipeline := languagePipeline("english")
	version := analyzercatalog.Version{
		ID: uuidVersionID("english"), AnalyzerID: analyzercatalog.ID(uuid.NewString()),
		IndexPipeline: pipeline, SearchPipeline: pipeline, StructuralFingerprint: "analyzer-fingerprint",
		Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	first, err := CompileVersion(version)
	if err != nil {
		t.Fatal(err)
	}
	second, err := CompileVersion(version)
	if err != nil {
		t.Fatal(err)
	}
	if first.CompatibilityFingerprint == "" || first.CompatibilityFingerprint != second.CompatibilityFingerprint || first.Index.CompatibilityFingerprint() != second.Index.CompatibilityFingerprint() {
		t.Fatalf("compatibility fingerprints are not deterministic: first=%+v second=%+v", first, second)
	}
}

func languagePipeline(language string) analyzercatalog.Pipeline {
	return analyzercatalog.Pipeline{
		Tokenizer: component(analyzercatalog.ComponentTokenizer, "standard", nil),
		TokenFilters: []analyzercatalog.Component{
			component(analyzercatalog.ComponentTokenFilter, "lowercase", nil),
			component(analyzercatalog.ComponentTokenFilter, "stop", map[string]catalogmodel.ParameterValue{"language": {Kind: catalogmodel.ParameterString, String: language}}),
			component(analyzercatalog.ComponentTokenFilter, "stemmer", map[string]catalogmodel.ParameterValue{"language": {Kind: catalogmodel.ParameterString, String: language}}),
		},
		EmitPositions: true,
		EmitOffsets:   true,
		OffsetUnit:    OffsetUnitUTF8Bytes,
	}
}

func component(kind analyzercatalog.ComponentKind, implementation string, parameters map[string]catalogmodel.ParameterValue) analyzercatalog.Component {
	return analyzercatalog.Component{Kind: kind, Implementation: implementation, Parameters: parameters}
}

func mustCompilePipeline(t *testing.T, pipeline analyzercatalog.Pipeline) CompiledPipeline {
	t.Helper()
	compiled, err := CompilePipeline(pipeline)
	if err != nil {
		t.Fatal(err)
	}
	return compiled
}

func pipelineTerms(tokens []PipelineToken) []string {
	out := make([]string, len(tokens))
	for index, token := range tokens {
		out[index] = token.Term
	}
	return out
}

func uuidVersionID(seed string) analyzercatalog.VersionID {
	return analyzercatalog.VersionID(uuid.NewSHA1(uuid.NameSpaceURL, []byte(seed)).String())
}
