package document

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
)

func TestCompileAndBuildStableFieldDocumentWithMultipleRepresentations(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := uuid.New()
	fieldID := uuid.New()
	standardVersion := testAnalyzerVersion(spaceID, domainID.String(), "standard", testPipeline("standard"))
	keywordVersion := testAnalyzerVersion(spaceID, domainID.String(), "keyword", testPipeline("keyword"))
	schema := schemamodel.DomainSchema{
		DomainID:  domainID,
		Mode:      schemamodel.SchemaModePermissive,
		NodeTypes: []schemamodel.NodeType{{ID: uuid.New(), Name: "Document", Payload: []schemamodel.FieldSpec{{ID: fieldID, Name: "body", Type: schemamodel.FieldTypeString}}}},
		Catalog: schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{
			standardVersion.ID: standardVersion,
			keywordVersion.ID:  keywordVersion,
		}},
	}
	projectionID := uuid.NewString()
	standardFieldID := uuid.NewString()
	keywordFieldID := uuid.NewString()
	version := indexmodel.Version{
		ID: uuidIndexVersionID("index-v1"), SpaceID: spaceID, DomainID: domainID.String(), Kind: indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{
			ProjectionID: projectionID, EntityKind: derivedmodel.EntityKindNode,
			Fields: []indexmodel.LexicalFieldConfiguration{
				{LexicalFieldID: standardFieldID, SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(standardVersion.ID), SearchAnalyzerVersionID: string(standardVersion.ID), EmitPositions: true, EmitOffsets: true},
				{LexicalFieldID: keywordFieldID, SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(keywordVersion.ID), SearchAnalyzerVersionID: string(keywordVersion.ID), EmitPositions: true, EmitOffsets: true},
			},
		}}},
	}
	plan, err := Compile(schema, version)
	if err != nil {
		t.Fatal(err)
	}
	nodeID := uuid.New()
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindPayload, FieldID: fieldID.String()}
	node := graphmodel.Node{
		ID: nodeID, DomainID: domainID, EntityRevision: 9,
		CanonicalFields: map[string]any{ref.Key(): "Graph Memory"}, DataRevisions: map[string]uint64{ref.Key(): 7},
		Content: "legacy content must not be read", Props: map[string]any{"legacy": "ignored"},
	}
	documents, err := plan.BuildNode(node)
	if err != nil {
		t.Fatal(err)
	}
	if len(documents) != 1 {
		t.Fatalf("documents = %d, want 1", len(documents))
	}
	document := documents[0]
	wantID, _ := LogicalDocumentID(projectionID, derivedmodel.EntityKindNode, nodeID.String())
	if document.ID != wantID || document.SourceRevision != 9 || len(document.Fields) != 2 {
		t.Fatalf("document = %+v", document)
	}
	byID := map[string]Field{}
	for _, field := range document.Fields {
		byID[field.LexicalFieldID] = field
	}
	if got, want := fieldTerms(byID[standardFieldID]), []string{"graph", "memory"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("standard terms = %v, want %v", got, want)
	}
	if got, want := fieldTerms(byID[keywordFieldID]), []string{"graph memory"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("keyword terms = %v, want %v", got, want)
	}
	for _, field := range document.Fields {
		if len(field.Values) != 1 || field.Values[0].SourceRevision != 7 || field.IndexAnalyzerCompatibilityFingerprint == "" || field.SearchAnalyzerCompatibilityFingerprint == "" {
			t.Fatalf("field binding/revision = %+v", field)
		}
	}
	encoded, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "legacy content") || strings.Contains(string(encoded), "ignored") {
		t.Fatalf("logical document used a legacy fallback: %s", encoded)
	}
	firstDigest, err := Digest(document)
	if err != nil {
		t.Fatal(err)
	}
	rebuilt, err := plan.BuildNode(node)
	if err != nil {
		t.Fatal(err)
	}
	secondDigest, _ := Digest(rebuilt[0])
	if firstDigest == "" || firstDigest != secondDigest {
		t.Fatalf("document digest is not deterministic: %q != %q", firstDigest, secondDigest)
	}

	renamed := schema
	renamed.NodeTypes = append([]schemamodel.NodeType(nil), schema.NodeTypes...)
	renamed.NodeTypes[0].Payload = append([]schemamodel.FieldSpec(nil), schema.NodeTypes[0].Payload...)
	renamed.NodeTypes[0].Name = "RenamedDocument"
	renamed.NodeTypes[0].Payload[0].Name = "renamed_body"
	renamedPlan, err := Compile(renamed, version)
	if err != nil {
		t.Fatal(err)
	}
	if plan.CompatibilityFingerprint != renamedPlan.CompatibilityFingerprint {
		t.Fatal("display-name changes altered the stable lexical plan fingerprint")
	}
}

func TestPermissiveWildcardUsesCanonicalDynamicFieldsAndExcludesMeta(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := uuid.New()
	analyzerVersion := testAnalyzerVersion(spaceID, domainID.String(), "standard", testPipeline("standard"))
	wildcardID, err := PermissiveWildcardFieldID(domainID.String(), derivedmodel.EntityKindNode)
	if err != nil {
		t.Fatal(err)
	}
	version := indexmodel.Version{
		ID: uuidIndexVersionID("wildcard"), SpaceID: spaceID, DomainID: domainID.String(), Kind: indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{
			ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode,
			Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: wildcardID, IndexAnalyzerVersionID: string(analyzerVersion.ID), SearchAnalyzerVersionID: string(analyzerVersion.ID), EmitPositions: true, EmitOffsets: true}},
		}}},
	}
	schema := schemamodel.DomainSchema{DomainID: domainID, Mode: schemamodel.SchemaModePermissive, Catalog: schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersion.ID: analyzerVersion}}}
	plan, err := Compile(schema, version)
	if err != nil {
		t.Fatal(err)
	}
	nodeID := uuid.New()
	property := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindProperty, DynamicPath: "custom"}
	payload := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindPayload, DynamicPath: "body"}
	meta := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindNode, EntityID: nodeID.String(), Kind: derivedmodel.DataKindMeta, DynamicPath: "secret"}
	node := graphmodel.Node{ID: nodeID, DomainID: domainID, EntityRevision: 5, CanonicalFields: map[string]any{
		property.Key(): map[string]any{"z": "Last", "a": []any{"First", 7}},
		payload.Key():  "Body",
		meta.Key():     "Never Index This",
	}}
	documents, err := plan.BuildNode(node)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := fieldTerms(documents[0].Fields[0]), []string{"body", "first", "last"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("wildcard terms = %v, want %v", got, want)
	}

	strict := schema
	strict.Mode = schemamodel.SchemaModeStrict
	if _, err := Compile(strict, version); err == nil {
		t.Fatal("Compile() accepted a permissive wildcard for a strict schema")
	}
}

func TestBuildEdgeRetainsRepeatedValueBoundaries(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := uuid.New()
	fieldID := uuid.New()
	analyzerVersion := testAnalyzerVersion(spaceID, domainID.String(), "edge-standard", testPipeline("standard"))
	version := indexmodel.Version{
		ID: uuidIndexVersionID("edge"), SpaceID: spaceID, DomainID: domainID.String(), Kind: indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{
			ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindEdge,
			Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(analyzerVersion.ID), SearchAnalyzerVersionID: string(analyzerVersion.ID), EmitPositions: true, EmitOffsets: true}},
		}}},
	}
	schema := schemamodel.DomainSchema{
		DomainID:  domainID,
		EdgeTypes: []schemamodel.EdgeType{{ID: uuid.New(), Properties: []schemamodel.FieldSpec{{ID: fieldID, Type: schemamodel.FieldTypeString, Repeated: true}}}},
		Catalog:   schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersion.ID: analyzerVersion}},
	}
	plan, err := Compile(schema, version)
	if err != nil {
		t.Fatal(err)
	}
	edgeID := uuid.New()
	ref := derivedmodel.DataRef{EntityKind: derivedmodel.EntityKindEdge, EntityID: edgeID.String(), Kind: derivedmodel.DataKindProperty, FieldID: fieldID.String()}
	documents, err := plan.BuildEdge(graphmodel.Edge{ID: edgeID, DomainID: domainID, EntityRevision: 4, CanonicalFields: map[string]any{ref.Key(): []any{"graph", "memory graph"}}})
	if err != nil {
		t.Fatal(err)
	}
	if len(documents) != 1 || len(documents[0].Fields) != 1 || len(documents[0].Fields[0].Values) != 2 {
		t.Fatalf("edge documents = %+v", documents)
	}
	values := documents[0].Fields[0].Values
	if values[0].Ordinal != 0 || values[1].Ordinal != 1 || values[0].Tokens[0].Position != 0 || values[1].Tokens[0].Position != 0 {
		t.Fatalf("repeated value boundaries were not retained: %+v", values)
	}
	if nodeDocuments, err := plan.BuildNode(graphmodel.Node{ID: uuid.New(), DomainID: domainID, EntityRevision: 1}); err != nil || len(nodeDocuments) != 0 {
		t.Fatalf("edge projection produced node documents: documents=%+v err=%v", nodeDocuments, err)
	}
}

func TestCompileRejectsDuplicateProjectionAndNilIdentities(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := uuid.New()
	fieldID := uuid.New()
	analyzerVersion := testAnalyzerVersion(spaceID, domainID.String(), "identity-standard", testPipeline("standard"))
	schema := schemamodel.DomainSchema{
		DomainID:  domainID,
		NodeTypes: []schemamodel.NodeType{{ID: uuid.New(), Properties: []schemamodel.FieldSpec{{ID: fieldID, Type: schemamodel.FieldTypeString}}}},
		Catalog:   schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersion.ID: analyzerVersion}},
	}
	projection := indexmodel.LexicalDocumentProjection{ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode, Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(analyzerVersion.ID), SearchAnalyzerVersionID: string(analyzerVersion.ID)}}}
	version := indexmodel.Version{ID: uuidIndexVersionID("identity"), SpaceID: spaceID, DomainID: domainID.String(), Kind: indexmodel.KindLexical, Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{projection}}}

	duplicate := version
	duplicate.Membership.LexicalProjections = append(duplicate.Membership.LexicalProjections, projection)
	if _, err := Compile(schema, duplicate); err == nil {
		t.Fatal("Compile() accepted a duplicate projection identity")
	}
	nilField := version
	nilField.Membership.LexicalProjections = append([]indexmodel.LexicalDocumentProjection(nil), version.Membership.LexicalProjections...)
	nilField.Membership.LexicalProjections[0].Fields = append([]indexmodel.LexicalFieldConfiguration(nil), version.Membership.LexicalProjections[0].Fields...)
	nilField.Membership.LexicalProjections[0].Fields[0].LexicalFieldID = uuid.Nil.String()
	if _, err := Compile(schema, nilField); err == nil {
		t.Fatal("Compile() accepted a nil lexical field identity")
	}
	plan, err := Compile(schema, version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plan.BuildNode(graphmodel.Node{ID: uuid.Nil, DomainID: domainID, EntityRevision: 1}); err == nil {
		t.Fatal("BuildNode() accepted a nil owner identity")
	}
}

func TestCompileRejectsUnavailableOrIncompatibleAnalyzer(t *testing.T) {
	spaceID := uuid.NewString()
	domainID := uuid.New()
	fieldID := uuid.New()
	analyzerVersion := testAnalyzerVersion(spaceID, domainID.String(), "standard", testPipeline("standard"))
	analyzerVersion.IndexPipeline.EmitOffsets = false
	schema := schemamodel.DomainSchema{
		DomainID:  domainID,
		NodeTypes: []schemamodel.NodeType{{ID: uuid.New(), Properties: []schemamodel.FieldSpec{{ID: fieldID, Type: schemamodel.FieldTypeString}}}},
		Catalog:   schemamodel.DomainCatalog{AnalyzerVersions: map[analyzercatalog.VersionID]analyzercatalog.Version{analyzerVersion.ID: analyzerVersion}},
	}
	version := indexmodel.Version{
		ID: uuidIndexVersionID("invalid"), SpaceID: spaceID, DomainID: domainID.String(), Kind: indexmodel.KindLexical,
		Membership: indexmodel.MembershipDefinition{LexicalProjections: []indexmodel.LexicalDocumentProjection{{ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode, Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(analyzerVersion.ID), SearchAnalyzerVersionID: string(analyzerVersion.ID), EmitOffsets: true}}}}},
	}
	if _, err := Compile(schema, version); err == nil {
		t.Fatal("Compile() accepted an analyzer that does not emit required offsets")
	}
}

func testAnalyzerVersion(spaceID, domainID, seed string, pipeline analyzercatalog.Pipeline) analyzercatalog.Version {
	return analyzercatalog.Version{
		ID:         analyzercatalog.VersionID(uuid.NewSHA1(uuid.NameSpaceURL, []byte(seed+"-version")).String()),
		AnalyzerID: analyzercatalog.ID(uuid.NewSHA1(uuid.NameSpaceURL, []byte(seed+"-analyzer")).String()),
		SpaceID:    spaceID, DomainID: domainID, IndexPipeline: pipeline, SearchPipeline: pipeline,
		StructuralFingerprint: seed + "-fingerprint", Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
}

func testPipeline(tokenizer string) analyzercatalog.Pipeline {
	return analyzercatalog.Pipeline{
		Tokenizer:     analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: tokenizer},
		TokenFilters:  []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}},
		EmitPositions: true, EmitOffsets: true, OffsetUnit: lexicalanalyzer.OffsetUnitUTF8Bytes,
	}
}

func uuidIndexVersionID(seed string) indexmodel.IndexVersionID {
	return indexmodel.IndexVersionID(uuid.NewSHA1(uuid.NameSpaceURL, []byte(seed)).String())
}

func fieldTerms(field Field) []string {
	var out []string
	for _, value := range field.Values {
		for _, token := range value.Tokens {
			out = append(out, token.Term)
		}
	}
	return out
}
