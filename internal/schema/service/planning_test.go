package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	graph "github.com/myceldb/mycel/internal/graph/model"
	"github.com/myceldb/mycel/internal/schema/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func schemaSource(domainID graph.DomainID, fields string) string {
	return `schema "Fixture" version "1" mode strict domain ` + domainID.String() + `
node Document {
` + fields + `
}
`
}

func TestSchemaPlanIsRevisionBoundAndApplyReplayIsDurable(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemoryStore()
	manager := NewManager(store)
	domainID := graph.DomainID(uuid.New())
	if err := manager.PutDomainSchemaGWL(ctx, domainID, schemaSource(domainID, "  title: string required")); err != nil {
		t.Fatal(err)
	}
	current, err := manager.GetDomainSchema(ctx, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Catalog.Revision != 1 {
		t.Fatalf("base revision = %d, want 1", current.Catalog.Revision)
	}
	base := current.Catalog.Revision
	plan, err := manager.PlanSchema(ctx, domainID, schemaSource(domainID, "  title: string required\n  summary?: string"), &base)
	if err != nil {
		t.Fatal(err)
	}
	if !plan.Applicable || plan.ID == "" || plan.StructuralFingerprint == "" || len(plan.Entities) != 1 {
		t.Fatalf("schema plan = %+v", plan)
	}
	result, err := manager.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, base, "apply-plan")
	if err != nil {
		t.Fatal(err)
	}
	if result.Revision != 2 || result.ActiveSchemaFingerprint == "" || len(result.CreatedResources) == 0 {
		t.Fatalf("apply result = %+v", result)
	}
	// The retained plan is removed after apply; replay is served from the
	// authoritative applied-plan record in the domain catalog.
	restarted := NewManager(store)
	replayed, err := restarted.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, base, "apply-plan")
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Revision != result.Revision || replayed.ActiveSchemaFingerprint != result.ActiveSchemaFingerprint {
		t.Fatalf("replayed result = %+v, want %+v", replayed, result)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, base, "different-key"); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("idempotency conflict code = %v, want ALREADY_EXISTS (err=%v)", status.Code(err), err)
	}
}

func TestSchemaPlanResolvesAndFencesActiveEmbeddingDefinitionDependencies(t *testing.T) {
	ctx := context.Background()
	store := storage.NewMemoryStore()
	manager := NewManager(store)
	domainID := graph.DomainID(uuid.New())
	if err := manager.PutDomainSchemaGWL(ctx, domainID, schemaSource(domainID, "  title: string required")); err != nil {
		t.Fatal(err)
	}
	current, err := manager.GetDomainSchema(ctx, domainID)
	if err != nil {
		t.Fatal(err)
	}
	entityID := current.NodeTypes[0].ID.String()
	fieldID := current.NodeTypes[0].Properties[0].ID.String()
	binding := definition.FieldBinding{BindingID: "title", OutputName: "title", Source: definition.SourceSelector{ValueKind: definition.SourceNodeProperty, EntityTypeID: entityID, FieldID: fieldID, Cardinality: definition.SourceSingle, Required: true}}
	resolved, err := resolveDefinitionBindingDependencies(current, []definition.FieldBinding{binding})
	if err != nil {
		t.Fatal(err)
	}
	definitionID := definition.ID(uuid.NewString())
	versionID := definition.VersionID(uuid.NewString())
	current.Catalog.EmbeddingDefinitions[definitionID] = definition.Definition{ID: definitionID, Key: "document", ActiveVersionID: versionID}
	current.Catalog.EmbeddingDefinitionVersions[versionID] = definition.Version{ID: versionID, DefinitionID: definitionID, FieldBindings: []definition.FieldBinding{binding}, ResolvedDependencies: resolved}
	if err := store.PutDomainSchema(ctx, current); err != nil {
		t.Fatal(err)
	}
	base := current.Catalog.Revision
	unchanged, err := manager.PlanSchema(ctx, domainID, schemaSource(domainID, "  title: string required"), &base)
	if err != nil {
		t.Fatal(err)
	}
	if !unchanged.Applicable || len(unchanged.ResolvedDependencies) != 1 || len(unchanged.DependencyDiagnostics) != 0 {
		t.Fatalf("unchanged dependency plan = %+v", unchanged)
	}
	changed, err := manager.PlanSchema(ctx, domainID, schemaSource(domainID, "  title: int required"), &base)
	if err != nil {
		t.Fatal(err)
	}
	if changed.Applicable || len(changed.DependencyDiagnostics) == 0 || changed.DependencyDiagnostics[0].Code != "SCHEMA_DEPENDENCY_FINGERPRINT_CHANGED" {
		t.Fatalf("changed dependency plan = %+v", changed)
	}
}

func TestSchemaPlanRejectsStaleAndDestructiveApply(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	domainID := graph.DomainID(uuid.New())
	initial := schemaSource(domainID, "  title: string required\n  summary?: string")
	if err := manager.PutDomainSchemaGWL(ctx, domainID, initial); err != nil {
		t.Fatal(err)
	}
	base := uint64(1)
	stale, err := manager.PlanSchema(ctx, domainID, schemaSource(domainID, "  title: string required\n  summary?: string\n  body?: string"), &base)
	if err != nil {
		t.Fatal(err)
	}
	scope := DomainCatalogScope{SpaceID: uuid.NewString(), DomainID: domainID}
	if _, err := manager.CreateAnalyzer(ctx, CreateAnalyzerInput{Scope: scope, Key: "revision-advance", DisplayName: "Revision advance", IdempotencyKey: "advance"}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domainID, stale.ID, stale.StructuralFingerprint, base, "apply-stale"); status.Code(err) != codes.Aborted {
		t.Fatalf("stale plan code = %v, want ABORTED (err=%v)", status.Code(err), err)
	}
	current, err := manager.GetDomainSchema(ctx, domainID)
	if err != nil {
		t.Fatal(err)
	}
	currentBase := current.Catalog.Revision
	destructive, err := manager.PlanSchema(ctx, domainID, schemaSource(domainID, "  title: string required"), &currentBase)
	if err != nil {
		t.Fatal(err)
	}
	if destructive.Applicable || len(destructive.DestructiveChangeDiagnostics) == 0 {
		t.Fatalf("destructive plan = %+v", destructive)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domainID, destructive.ID, destructive.StructuralFingerprint, currentBase, "apply-destructive"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("destructive apply code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
}

func TestSchemaPlanCacheEvictsLeastRecentlyUsedByEntryAndByteLimits(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	manager.planCache = newSchemaPlanCache(2, 1<<20)
	firstDomain := graph.DomainID(uuid.New())
	first, err := manager.PlanSchema(ctx, firstDomain, schemaSource(firstDomain, "  title: string"), nil)
	if err != nil {
		t.Fatal(err)
	}
	secondDomain := graph.DomainID(uuid.New())
	second, err := manager.PlanSchema(ctx, secondDomain, schemaSource(secondDomain, "  title: string"), nil)
	if err != nil {
		t.Fatal(err)
	}
	thirdDomain := graph.DomainID(uuid.New())
	if _, err := manager.PlanSchema(ctx, thirdDomain, schemaSource(thirdDomain, "  title: string"), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, firstDomain, first.ID, first.StructuralFingerprint, first.BaseRevision, "evicted-entry"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("entry-evicted plan code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, secondDomain, second.ID, second.StructuralFingerprint, second.BaseRevision, "retained-entry"); err != nil {
		t.Fatalf("recent plan was evicted: %v", err)
	}

	byteLimited := NewManager(storage.NewMemoryStore())
	byteLimited.planCache = newSchemaPlanCache(10, 1)
	byteDomain := graph.DomainID(uuid.New())
	bytePlan, err := byteLimited.PlanSchema(ctx, byteDomain, schemaSource(byteDomain, "  title: string"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := byteLimited.ApplySchemaPlan(ctx, byteDomain, bytePlan.ID, bytePlan.StructuralFingerprint, bytePlan.BaseRevision, "evicted-bytes"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("byte-evicted plan code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
}

func TestSchemaPlanExpiresWithoutAuthoritativeMutation(t *testing.T) {
	ctx := context.Background()
	manager := NewManager(storage.NewMemoryStore())
	domainID := graph.DomainID(uuid.New())
	now := time.Unix(1_700_000_000, 0).UTC()
	manager.now = func() time.Time { return now }
	plan, err := manager.PlanSchema(ctx, domainID, schemaSource(domainID, "  title: string"), nil)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(schemaPlanTTL + time.Second)
	if _, err := manager.ApplySchemaPlan(ctx, domainID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "expired"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expired plan code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := manager.GetDomainSchema(ctx, domainID); err == nil {
		t.Fatal("expired plan mutated authoritative schema")
	}
}
