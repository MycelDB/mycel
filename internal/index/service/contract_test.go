package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
)

type fakeEmbeddingTypes struct {
	value catalogmodel.EmbeddingType
}

func (f fakeEmbeddingTypes) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return f.value, nil
}

func TestCatalogContractResolverPinsDefinitionsAndType(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	typeID := uuid.NewString()
	definitionID := definitionmodel.ID(uuid.NewString())
	versionID := definitionmodel.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("type")
	definitionFingerprint, _ := populationDigestForTest("definition")
	authority.current.Catalog.EmbeddingDefinitionVersions[versionID] = definitionmodel.Version{
		ID: versionID, DefinitionID: definitionID, Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, EmbeddingTypeUsageClaimID: uuid.NewString(),
		ClaimBindingState: catalogmodel.LocalClaimBound, GenerationMode: definitionmodel.GenerationExternal,
		StructuralFingerprint: definitionFingerprint, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
		ETag: "opaque", CreateRevision: 1, UpdateRevision: 1, CreateTime: time.Now().UTC(), UpdateTime: time.Now().UTC(),
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{
		ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "openai/text-embedding-3-small/v1", Dimensions: 4,
		NumericalContract:     catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricInnerProduct, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true},
		StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleDeprecated,
	}})
	if err != nil {
		t.Fatal(err)
	}
	contract, err := resolver.ResolveVectorContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []string{string(versionID), string(versionID)}, typeID)
	if err != nil {
		t.Fatalf("ResolveVectorContract() error = %v", err)
	}
	if contract.EmbeddingTypeID != typeID || contract.EmbeddingTypeFingerprint != fingerprint || contract.Dimensions != 4 || contract.Metric != "INNER_PRODUCT" || len(contract.Dependencies) != 2 {
		t.Fatalf("ResolveVectorContract() = %#v", contract)
	}
}

func TestCatalogContractResolverRejectsDefinitionOutsideWorkspace(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	typeID := uuid.NewString()
	versionID := definitionmodel.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("type")
	authority.current.Catalog.EmbeddingDefinitionVersions[versionID] = definitionmodel.Version{
		ID: versionID, DefinitionID: definitionmodel.ID(uuid.NewString()), Version: 1, SpaceID: "another-workspace", DomainID: domainID.String(),
		EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, ClaimBindingState: catalogmodel.LocalClaimBound,
		StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{
		ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "openai/text-embedding-3-small/v1", StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive,
	}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.ResolveVectorContract(context.Background(), Scope{SpaceID: "workspace-a", DomainID: domainID.String()}, []string{string(versionID)}, typeID); err == nil {
		t.Fatal("ResolveVectorContract() accepted a definition version from another workspace")
	}
}

func TestCatalogContractResolverRejectsUnboundDefinition(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	typeID := uuid.NewString()
	versionID := definitionmodel.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("type")
	authority.current.Catalog.EmbeddingDefinitionVersions[versionID] = definitionmodel.Version{
		ID: versionID, DefinitionID: definitionmodel.ID(uuid.NewString()), Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, ClaimBindingState: catalogmodel.LocalClaimAbandoned,
		StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "space-a", StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.ResolveVectorContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []string{string(versionID)}, typeID); err == nil {
		t.Fatal("ResolveVectorContract() accepted an unbound definition version")
	}
}

func TestCatalogContractResolverPinsLexicalFieldsAndAnalyzers(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	fieldID := uuid.New()
	entityTypeID := uuid.New()
	analyzerID := analyzercatalog.ID(uuid.NewString())
	analyzerVersionID := analyzercatalog.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("analyzer")
	authority.current.NodeTypes = []schemamodel.NodeType{{
		ID: entityTypeID, Name: "Document", Properties: []schemamodel.FieldSpec{{ID: fieldID, Name: "body", Type: schemamodel.FieldTypeString}},
	}}
	authority.current.Catalog.AnalyzerVersions[analyzerVersionID] = analyzercatalog.Version{
		ID: analyzerVersionID, AnalyzerID: analyzerID, Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		IndexPipeline: testLexicalPipeline(), SearchPipeline: testLexicalPipeline(),
		StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{}})
	if err != nil {
		t.Fatal(err)
	}
	contract, err := resolver.ResolveLexicalContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []indexmodel.LexicalDocumentProjection{{
		ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode,
		Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(analyzerVersionID), SearchAnalyzerVersionID: string(analyzerVersionID), EmitPositions: true, EmitOffsets: true}},
	}})
	if err != nil {
		t.Fatalf("ResolveLexicalContract() error = %v", err)
	}
	if len(contract.Dependencies) != 2 || contract.Dependencies[0].Identity.ResourceType != "analyzer_version" || contract.Dependencies[1].Identity.ResourceType != "schema_field" || contract.Dependencies[1].Identity.ResourceID != entityTypeID.String() || contract.Dependencies[1].Identity.VersionID != fieldID.String() {
		t.Fatalf("ResolveLexicalContract() dependencies = %#v", contract.Dependencies)
	}

	authority.current.NodeTypes[0].Properties[0].Type = schemamodel.FieldTypeInt
	if _, err := resolver.ResolveLexicalContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []indexmodel.LexicalDocumentProjection{{
		ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode,
		Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: fieldID.String(), IndexAnalyzerVersionID: string(analyzerVersionID), SearchAnalyzerVersionID: string(analyzerVersionID)}},
	}}); err == nil {
		t.Fatal("ResolveLexicalContract() accepted a non-string source field")
	}
}

func TestCatalogContractResolverAcceptsOnlyTheStablePermissiveWildcard(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	authority.current.Mode = schemamodel.SchemaModePermissive
	analyzerID := analyzercatalog.ID(uuid.NewString())
	analyzerVersionID := analyzercatalog.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("analyzer")
	authority.current.Catalog.AnalyzerVersions[analyzerVersionID] = analyzercatalog.Version{
		ID: analyzerVersionID, AnalyzerID: analyzerID, Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		IndexPipeline: testLexicalPipeline(), SearchPipeline: testLexicalPipeline(), StructuralFingerprint: fingerprint,
		Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{}})
	if err != nil {
		t.Fatal(err)
	}
	wildcardID, err := lexicaldocument.PermissiveWildcardFieldID(domainID.String(), derivedmodel.EntityKindNode)
	if err != nil {
		t.Fatal(err)
	}
	contract, err := resolver.ResolveLexicalContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []indexmodel.LexicalDocumentProjection{{
		ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode,
		Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: wildcardID, IndexAnalyzerVersionID: string(analyzerVersionID), SearchAnalyzerVersionID: string(analyzerVersionID), EmitPositions: true, EmitOffsets: true}},
	}})
	if err != nil {
		t.Fatalf("ResolveLexicalContract() wildcard error = %v", err)
	}
	if len(contract.Dependencies) != 2 || contract.Dependencies[1].Identity.ResourceType != "schema_permissive_wildcard" || contract.Dependencies[1].Identity.ResourceID != wildcardID {
		t.Fatalf("wildcard dependencies = %#v", contract.Dependencies)
	}
	authority.current.Mode = schemamodel.SchemaModeStrict
	if _, err := resolver.ResolveLexicalContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []indexmodel.LexicalDocumentProjection{{
		ProjectionID: uuid.NewString(), EntityKind: derivedmodel.EntityKindNode,
		Fields: []indexmodel.LexicalFieldConfiguration{{LexicalFieldID: uuid.NewString(), SourceFieldID: wildcardID, IndexAnalyzerVersionID: string(analyzerVersionID), SearchAnalyzerVersionID: string(analyzerVersionID)}},
	}}); err == nil {
		t.Fatal("ResolveLexicalContract() accepted wildcard in strict mode")
	}
}

func testLexicalPipeline() analyzercatalog.Pipeline {
	return analyzercatalog.Pipeline{
		Tokenizer:     analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "standard"},
		TokenFilters:  []analyzercatalog.Component{{Kind: analyzercatalog.ComponentTokenFilter, Implementation: "lowercase"}},
		EmitPositions: true, EmitOffsets: true, OffsetUnit: lexicalanalyzer.OffsetUnitUTF8Bytes,
	}
}

func populationDigestForTest(value string) (string, error) {
	return indexmodel.RequestDigest(value)
}
