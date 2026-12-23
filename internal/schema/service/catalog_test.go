package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
	"github.com/myceldb/mycel/internal/schema/storage"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testCatalogScope() DomainCatalogScope {
	return DomainCatalogScope{SpaceID: uuid.NewString(), DomainID: graph.DomainID(uuid.New())}
}

func externalDefinitionVersionInput(scope DomainCatalogScope, definitionID definition.ID, etag, key string) CreateEmbeddingDefinitionVersionInput {
	return CreateEmbeddingDefinitionVersionInput{
		Scope:                     scope,
		DefinitionID:              definitionID,
		EmbeddingTypeID:           uuid.NewString(),
		EmbeddingTypeFingerprint:  "immutable-type-fingerprint",
		EmbeddingTypeUsageClaimID: uuid.NewString(),
		GenerationMode:            definition.GenerationExternal,
		DefinitionExpectedETag:    etag,
		IdempotencyKey:            key,
		FieldBindings: []definition.FieldBinding{{
			OutputName: "text",
			Order:      0,
			Source: definition.SourceSelector{
				ValueKind:   definition.SourceDynamicPath,
				DynamicPath: "payload.text",
				Cardinality: definition.SourceSingle,
				Required:    true,
			},
		}},
	}
}

func TestEnsureEmbeddingBackfillActionAfterCompletion(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	scope := testCatalogScope()
	if err := manager.PutDomainSchema(ctx, schema.DomainSchema{DomainID: scope.DomainID, Mode: schema.SchemaModeStrict}); err != nil {
		t.Fatal(err)
	}
	created, err := manager.CreateEmbeddingDefinition(ctx, CreateEmbeddingDefinitionInput{Scope: scope, Key: "document-body", DisplayName: "Document body", IdempotencyKey: "create-definition"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := manager.CreateEmbeddingDefinitionVersion(ctx, externalDefinitionVersionInput(scope, created.ID, created.ETag, "create-version"))
	if err != nil {
		t.Fatal(err)
	}
	pending, err := manager.ListSchemaBackfillActions(ctx, scope, schema.SchemaBackfillPending)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending=%+v err=%v", pending, err)
	}
	leased, err := manager.AcquireSchemaBackfillAction(ctx, AcquireSchemaBackfillInput{Scope: scope, ID: pending[0].ID, WorkerID: "worker", LeaseDuration: time.Minute, IdempotencyKey: "lease"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.CompleteSchemaBackfillAction(ctx, FinishSchemaBackfillInput{Scope: scope, ID: leased.ID, WorkerID: "worker", ExpectedLeaseGeneration: leased.LeaseGeneration, IdempotencyKey: "complete"}); err != nil {
		t.Fatal(err)
	}
	ensured, err := manager.EnsureEmbeddingBackfillAction(ctx, scope, string(version.ID), "reconcile-graph-revision-31")
	if err != nil {
		t.Fatal(err)
	}
	if ensured.State != schema.SchemaBackfillPending || ensured.ID == pending[0].ID || ensured.DefinitionVersionID != string(version.ID) {
		t.Fatalf("ensured=%+v original=%+v", ensured, pending[0])
	}
	replayed, err := manager.EnsureEmbeddingBackfillAction(ctx, scope, string(version.ID), "reconcile-graph-revision-31")
	if err != nil || replayed.ID != ensured.ID {
		t.Fatalf("replayed=%+v err=%v ensured=%+v", replayed, err, ensured)
	}
}

func TestDomainCatalogDefinitionLifecycleAndClaimTombstone(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	scope := testCatalogScope()
	if err := manager.PutDomainSchema(ctx, schema.DomainSchema{DomainID: scope.DomainID, Name: "graph", Mode: schema.SchemaModeStrict, NodeTypes: []schema.NodeType{{Name: "Document", Labels: []string{"Document"}}}}); err != nil {
		t.Fatal(err)
	}
	created, err := manager.CreateEmbeddingDefinition(ctx, CreateEmbeddingDefinitionInput{Scope: scope, Key: "document-body", DisplayName: "Document body", IdempotencyKey: "create-definition"})
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := manager.CreateEmbeddingDefinition(ctx, CreateEmbeddingDefinitionInput{Scope: scope, Key: "document-body", DisplayName: "Document body", IdempotencyKey: "create-definition"})
	if err != nil || replayed.ID != created.ID || replayed.ETag != created.ETag {
		t.Fatalf("idempotent definition replay = %+v, %v", replayed, err)
	}
	versionInput := externalDefinitionVersionInput(scope, created.ID, created.ETag, "create-version")
	version, err := manager.CreateEmbeddingDefinitionVersion(ctx, versionInput)
	if err != nil {
		t.Fatal(err)
	}
	if version.Version != 1 || version.StructuralFingerprint == "" || version.ClaimBindingState != catalogmodel.LocalClaimBound || version.Readiness != catalogmodel.ReadinessReady {
		t.Fatalf("definition version = %+v", version)
	}
	actions, err := manager.ListSchemaBackfillActions(ctx, scope, schema.SchemaBackfillPending)
	if err != nil || len(actions) != 1 || actions[0].Kind != schema.SchemaBackfillEmbedding || actions[0].DefinitionVersionID != string(version.ID) {
		t.Fatalf("direct definition version backfill actions = %+v, %v", actions, err)
	}
	claim, err := manager.GetEmbeddingDefinitionClaim(ctx, scope, version.EmbeddingTypeUsageClaimID)
	if err != nil || claim.State != catalogmodel.LocalClaimBound || claim.Root.VersionID != string(version.ID) {
		t.Fatalf("bound definition claim = %+v, %v", claim, err)
	}
	activeDefinition, activeVersion, err := manager.ActivateEmbeddingDefinitionVersion(ctx, scope, version.ID, version.ETag, "activate-version")
	if err != nil {
		t.Fatal(err)
	}
	if activeDefinition.ActiveVersionID != version.ID || activeVersion.ID != version.ID {
		t.Fatalf("activation = definition %+v version %+v", activeDefinition, activeVersion)
	}
	deprecated, err := manager.SetEmbeddingDefinitionVersionLifecycle(ctx, scope, version.ID, catalogmodel.LifecycleDeprecated, version.ETag, "deprecate-version")
	if err != nil {
		t.Fatal(err)
	}
	retired, err := manager.SetEmbeddingDefinitionVersionLifecycle(ctx, scope, version.ID, catalogmodel.LifecycleRetired, deprecated.ETag, "retire-version")
	if err != nil {
		t.Fatal(err)
	}
	if retired.Lifecycle != catalogmodel.LifecycleRetired {
		t.Fatalf("lifecycle = %s, want RETIRED", retired.Lifecycle)
	}
	cleared, err := manager.GetEmbeddingDefinition(ctx, scope, created.ID)
	if err != nil || cleared.ActiveVersionID != "" {
		t.Fatalf("retirement did not clear active pointer: %+v, %v", cleared, err)
	}
	deleted, tombstones, err := manager.DeleteEmbeddingDefinition(ctx, scope, created.ID, cleared.ETag, "delete-definition")
	if err != nil {
		t.Fatal(err)
	}
	if deleted.DeleteTime.IsZero() || len(tombstones) != 1 || tombstones[0].UsageClaimID != version.EmbeddingTypeUsageClaimID || tombstones[0].State != catalogmodel.LocalClaimDeleted {
		t.Fatalf("deleted definition/tombstones = %+v / %+v", deleted, tombstones)
	}
	claim, err = manager.GetEmbeddingDefinitionClaim(ctx, scope, version.EmbeddingTypeUsageClaimID)
	if err != nil || claim.State != catalogmodel.LocalClaimDeleted {
		t.Fatalf("deleted definition claim = %+v, %v", claim, err)
	}
	persisted, err := manager.GetDomainSchema(ctx, scope.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.Name != "graph" || len(persisted.NodeTypes) != 1 {
		t.Fatalf("catalog mutation replaced graph schema: %+v", persisted)
	}
}

func TestEmbeddingDefinitionStableFieldResolutionBuildsReverseDependencyIndex(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	scope := testCatalogScope()
	if err := manager.PutDomainSchema(ctx, schema.DomainSchema{DomainID: scope.DomainID, NodeTypes: []schema.NodeType{{Name: "Document", Properties: []schema.FieldSpec{{Name: "body", Type: schema.FieldTypeString}}}}}); err != nil {
		t.Fatal(err)
	}
	graphSchema, err := manager.GetDomainSchema(ctx, scope.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	entityID := graphSchema.NodeTypes[0].ID.String()
	fieldID := graphSchema.NodeTypes[0].Properties[0].ID.String()
	parent, err := manager.CreateEmbeddingDefinition(ctx, CreateEmbeddingDefinitionInput{Scope: scope, Key: "stable-field", DisplayName: "Stable field", IdempotencyKey: "stable-field"})
	if err != nil {
		t.Fatal(err)
	}
	input := externalDefinitionVersionInput(scope, parent.ID, parent.ETag, "stable-field-v1")
	input.FieldBindings[0].Source = definition.SourceSelector{ValueKind: definition.SourceNodeProperty, EntityTypeID: entityID, FieldID: fieldID, Cardinality: definition.SourceSingle, Required: true}
	version, err := manager.CreateEmbeddingDefinitionVersion(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if len(version.ResolvedDependencies) != 2 || version.ResolvedDependencies[1].Identity.ResourceType != "schema_field" {
		t.Fatalf("resolved dependencies = %+v", version.ResolvedDependencies)
	}
	if _, _, err := manager.ActivateEmbeddingDefinitionVersion(ctx, scope, version.ID, version.ETag, "activate-stable"); err != nil {
		t.Fatal(err)
	}
	stored, err := manager.GetDomainSchema(ctx, scope.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	key := definitionBindingDependencyKey(input.FieldBindings[0].Source)
	if targets := stored.Catalog.ReverseDependencies[key]; len(targets) != 1 || targets[0].VersionID != string(version.ID) {
		t.Fatalf("reverse dependency targets = %+v", targets)
	}
	currentParent, err := manager.GetEmbeddingDefinition(ctx, scope, parent.ID)
	if err != nil {
		t.Fatal(err)
	}
	invalid := externalDefinitionVersionInput(scope, parent.ID, currentParent.ETag, "invalid-stable-field")
	invalid.FieldBindings[0].Source = definition.SourceSelector{ValueKind: definition.SourceNodeProperty, EntityTypeID: entityID, FieldID: uuid.NewString(), Cardinality: definition.SourceSingle}
	if _, err := manager.CreateEmbeddingDefinitionVersion(ctx, invalid); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unresolved stable field code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
}

func TestDirectSchemaReplacementAndDeletePreserveDomainCatalog(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	scope := testCatalogScope()
	created, err := manager.CreateAnalyzer(ctx, CreateAnalyzerInput{Scope: scope, Key: "custom", DisplayName: "Custom", IdempotencyKey: "create-analyzer"})
	if err != nil {
		t.Fatal(err)
	}
	if err := manager.PutDomainSchema(ctx, schema.DomainSchema{DomainID: scope.DomainID, Name: "replacement", Mode: schema.SchemaModeWarn}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.GetAnalyzer(ctx, scope, created.ID); err != nil {
		t.Fatalf("direct schema replacement lost catalog: %v", err)
	}
	if err := manager.DeleteDomainSchema(ctx, scope.DomainID); err != nil {
		t.Fatal(err)
	}
	value, err := manager.GetDomainSchema(ctx, scope.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	if value.Name != "" || value.Mode != schema.SchemaModePermissive {
		t.Fatalf("schema delete did not clear graph schema: %+v", value)
	}
	if _, err := manager.GetAnalyzer(ctx, scope, created.ID); err != nil {
		t.Fatalf("schema delete lost catalog: %v", err)
	}
}

func TestDomainCatalogRevisionPreconditionRejectsStaleWholeState(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	scope := testCatalogScope()
	if _, err := manager.CreateAnalyzer(ctx, CreateAnalyzerInput{Scope: scope, Key: "first", DisplayName: "First", IdempotencyKey: "first"}); err != nil {
		t.Fatal(err)
	}
	current, err := manager.GetDomainSchema(ctx, scope.DomainID)
	if err != nil {
		t.Fatal(err)
	}
	stale := current
	stale.ID = uuid.New()
	stale.Catalog.Revision = 1
	stale.Catalog.Analyzers = map[analyzercatalog.ID]analyzercatalog.Analyzer{}
	expected := uint64(0)
	payload, err := json.Marshal(schemaPutRecord{Schema: stale, ExpectedCatalogRevision: &expected})
	if err != nil {
		t.Fatal(err)
	}
	err = manager.applySchemaPut(ctx, wal.Record{Type: recordTypeSchemaPut, SchemaVersion: 1, Encoding: wal.PayloadEncodingJSON, Payload: payload})
	if status.Code(err) != codes.Aborted {
		t.Fatalf("stale catalog apply code = %v, want ABORTED (err=%v)", status.Code(err), err)
	}
	items, err := manager.ListAnalyzers(ctx, scope, false)
	if err != nil || len(items) != 1 {
		t.Fatalf("stale apply changed catalog: items=%+v err=%v", items, err)
	}
}

func TestAnalyzerVersionsAreImmutableAndBuiltinsSeedIdempotently(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	scope := testCatalogScope()
	if err := manager.SeedAnalyzerBuiltins(ctx, scope); err != nil {
		t.Fatal(err)
	}
	if err := manager.SeedAnalyzerBuiltins(ctx, scope); err != nil {
		t.Fatalf("second seed: %v", err)
	}
	items, err := manager.ListAnalyzers(ctx, scope, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 5 {
		t.Fatalf("built-in analyzer count = %d, want 5", len(items))
	}
	for _, item := range items {
		if !item.BuiltIn || item.ActiveVersionID == "" {
			t.Fatalf("built-in analyzer is not active: %+v", item)
		}
		version, err := manager.GetAnalyzerVersion(ctx, scope, item.ActiveVersionID)
		if err != nil {
			t.Fatal(err)
		}
		compiled, err := lexicalanalyzer.CompileVersion(version)
		if err != nil || compiled.CompatibilityFingerprint == "" {
			t.Fatalf("built-in analyzer is not executable: version=%+v compiled=%+v err=%v", version, compiled, err)
		}
	}
	custom, err := manager.CreateAnalyzer(ctx, CreateAnalyzerInput{Scope: scope, Key: "case-sensitive", DisplayName: "Case sensitive", IdempotencyKey: "custom"})
	if err != nil {
		t.Fatal(err)
	}
	pipeline := analyzercatalog.Pipeline{Tokenizer: analyzercatalog.Component{Kind: analyzercatalog.ComponentTokenizer, Implementation: "keyword"}, EmitPositions: true}
	version, err := manager.CreateAnalyzerVersion(ctx, CreateAnalyzerVersionInput{Scope: scope, AnalyzerID: custom.ID, IndexPipeline: pipeline, SearchPipeline: pipeline, AnalyzerExpectedETag: custom.ETag, IdempotencyKey: "custom-v1"})
	if err != nil {
		t.Fatal(err)
	}
	if version.StructuralFingerprint == "" || version.Readiness != catalogmodel.ReadinessReady {
		t.Fatalf("analyzer version = %+v", version)
	}
	invalid := pipeline
	invalid.Tokenizer.Implementation = "provider-defined-code"
	if _, err := manager.CreateAnalyzerVersion(ctx, CreateAnalyzerVersionInput{Scope: scope, AnalyzerID: custom.ID, IndexPipeline: invalid, SearchPipeline: pipeline, AnalyzerExpectedETag: custom.ETag, IdempotencyKey: "invalid"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unsupported analyzer implementation code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
	invalid = pipeline
	invalid.Tokenizer.Parameters = map[string]catalogmodel.ParameterValue{"provider_code": {Kind: catalogmodel.ParameterString, String: "unsafe"}}
	if _, err := manager.CreateAnalyzerVersion(ctx, CreateAnalyzerVersionInput{Scope: scope, AnalyzerID: custom.ID, IndexPipeline: invalid, SearchPipeline: pipeline, AnalyzerExpectedETag: custom.ETag, IdempotencyKey: "invalid-parameters"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unsupported analyzer parameters code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
}
