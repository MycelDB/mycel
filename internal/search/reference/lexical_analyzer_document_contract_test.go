package reference_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"unicode"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

func TestLexicalAnalyzerAndLogicalDocumentPermanentContract(t *testing.T) {
	path := filepath.Join("testdata", "lexical_analyzer_document_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		SchemaVersion  int    `json:"schema_version"`
		RuntimeVersion string `json:"runtime_version"`
		UnicodeVersion string `json:"unicode_version"`
		Limits         struct {
			SourceValueBytes uint32 `json:"maximum_source_value_bytes"`
			MappedRunes      int    `json:"maximum_mapped_runes"`
			MappingChecks    int    `json:"maximum_mapping_comparisons"`
			TermBytes        uint32 `json:"maximum_normalized_term_bytes"`
			Tokens           uint32 `json:"maximum_tokens_per_document"`
			StopWordBytes    int    `json:"maximum_stop_word_bytes"`
		} `json:"limits"`
		AnalyzerCases []struct {
			Name     string                          `json:"name"`
			Builtin  string                          `json:"builtin"`
			Input    string                          `json:"input"`
			Expected []lexicalanalyzer.PipelineToken `json:"expected"`
		} `json:"analyzer_cases"`
		Logical struct {
			SpaceID                 string `json:"space_id"`
			DomainID                string `json:"domain_id"`
			EntityTypeID            string `json:"entity_type_id"`
			SourceFieldID           string `json:"source_field_id"`
			AnalyzerID              string `json:"analyzer_id"`
			AnalyzerVersionID       string `json:"analyzer_version_id"`
			IndexVersionID          string `json:"index_version_id"`
			ProjectionID            string `json:"projection_id"`
			LexicalFieldID          string `json:"lexical_field_id"`
			OwnerID                 string `json:"owner_id"`
			SourceRevision          uint64 `json:"source_revision"`
			FieldRevision           uint64 `json:"field_revision"`
			SourceValue             string `json:"source_value"`
			ExpectedDocumentID      string `json:"expected_document_id"`
			ExpectedPlanFingerprint string `json:"expected_plan_fingerprint"`
			ExpectedDocumentDigest  string `json:"expected_document_digest"`
		} `json:"logical_document"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture.SchemaVersion != 1 || fixture.RuntimeVersion != lexicalanalyzer.PipelineRuntimeVersion || fixture.UnicodeVersion != unicode.Version || len(fixture.AnalyzerCases) != 5 {
		t.Fatalf("analyzer fixture identity drifted: runtime=%q unicode=%q", fixture.RuntimeVersion, fixture.UnicodeVersion)
	}
	if fixture.Limits.SourceValueBytes != lexicalsegment.MaximumSourceValueBytes || fixture.Limits.MappedRunes != lexicalanalyzer.MaximumAnalyzerMappedRunes || fixture.Limits.MappingChecks != lexicalanalyzer.MaximumAnalyzerMappingComparisons || fixture.Limits.TermBytes != lexicalsegment.MaximumNormalizedTermBytes || fixture.Limits.Tokens != lexicalsegment.MaximumTokensPerDocument || fixture.Limits.StopWordBytes != lexicalanalyzer.MaximumAnalyzerStopWordBytes {
		t.Fatalf("analyzer admission limits drifted: %+v", fixture.Limits)
	}
	for _, contract := range fixture.AnalyzerCases {
		t.Run(contract.Name, func(t *testing.T) {
			compiled, err := lexicalanalyzer.CompilePipeline(referenceBuiltinPipeline(contract.Builtin))
			if err != nil {
				t.Fatal(err)
			}
			got, err := compiled.Analyze(contract.Input)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, contract.Expected) {
				t.Fatalf("tokens = %+v, want %+v", got, contract.Expected)
			}
		})
	}

	logical := fixture.Logical
	domainID := uuid.MustParse(logical.DomainID)
	analyzerVersionID := analyzercatalog.VersionID(logical.AnalyzerVersionID)
	pipeline := referenceBuiltinPipeline("standard")
	analyzerVersion := analyzercatalog.Version{
		ID: analyzerVersionID, AnalyzerID: analyzercatalog.ID(logical.AnalyzerID), Version: 1,
		SpaceID: logical.SpaceID, DomainID: logical.DomainID, IndexPipeline: pipeline, SearchPipeline: pipeline,
		StructuralFingerprint: "fixture-analyzer-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	schema := schemamodel.DomainSchema{
		DomainID: domainID, Mode: schemamodel.SchemaModePermissive,
		NodeTypes: []schemamodel.NodeType{{ID: uuid.MustParse(logical.EntityTypeID), Name: "Document", Payload: []schemamodel.FieldSpec{{ID: uuid.MustParse(logical.SourceFieldID), Name: "body", Type: schemamodel.FieldTypeString}}}},
		Catalog:   schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersionID: analyzerVersion}},
	}
	version := indexmodel.Version{
		ID: indexmodel.IndexVersionID(logical.IndexVersionID), SpaceID: logical.SpaceID, DomainID: logical.DomainID, Kind: indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{
			ProjectionID: logical.ProjectionID, EntityKind: derivedmodel.EntityKindNode,
			Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: logical.LexicalFieldID, SourceFieldID: logical.SourceFieldID, IndexAnalyzerVersionID: logical.AnalyzerVersionID, SearchAnalyzerVersionID: logical.AnalyzerVersionID, EmitPositions: true, EmitOffsets: true}},
		}}},
	}
	plan, err := lexicaldocument.Compile(schema, version)
	if err != nil {
		t.Fatal(err)
	}
	ownerID := uuid.MustParse(logical.OwnerID)
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: logical.OwnerID, Kind: derivedmodel.DataKindPayload, FieldID: logical.SourceFieldID}
	documents, err := plan.BuildNode(graphmodel.Node{ID: ownerID, DomainID: domainID, EntityRevision: logical.SourceRevision, CanonicalFields: map[string]any{ref.Key(): logical.SourceValue}, DataRevisions: map[string]uint64{ref.Key(): logical.FieldRevision}})
	if err != nil {
		t.Fatal(err)
	}
	if len(documents) != 1 {
		t.Fatalf("documents = %d, want 1", len(documents))
	}
	digest, err := lexicaldocument.Digest(documents[0])
	if err != nil {
		t.Fatal(err)
	}
	if documents[0].ID != logical.ExpectedDocumentID || plan.CompatibilityFingerprint != logical.ExpectedPlanFingerprint || digest != logical.ExpectedDocumentDigest {
		t.Fatalf("logical contract drifted: document_id=%s plan=%s digest=%s", documents[0].ID, plan.CompatibilityFingerprint, digest)
	}
}

func referenceBuiltinPipeline(name string) analyzercatalog.Pipeline {
	pipeline := analyzercatalog.Pipeline{
		Tokenizer:     analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: name},
		TokenFilters:  []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}},
		EmitPositions: true, EmitOffsets: true, OffsetUnit: lexicalanalyzer.OffsetUnitUTF8Bytes,
	}
	if name == "english" || name == "french" {
		pipeline.Tokenizer.Implementation = "standard"
		pipeline.TokenFilters = append(pipeline.TokenFilters,
			analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "stop", Parameters: map[string]catalogmodel.ParameterValue{"language": {Kind: catalogmodel.ParameterString, String: name}}},
			analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "stemmer", Parameters: map[string]catalogmodel.ParameterValue{"language": {Kind: catalogmodel.ParameterString, String: name}}},
		)
	}
	return pipeline
}
