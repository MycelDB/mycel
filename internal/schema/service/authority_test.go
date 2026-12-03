package service

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/google/uuid"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	"github.com/myceldb/mycel/internal/schema/storage"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	spacemodel "github.com/myceldb/mycel/internal/space/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fixedDomainSpaceResolver struct {
	domain graphmodel.Domain
}

func (r fixedDomainSpaceResolver) GetDomain(_ context.Context, domainID string) (graphmodel.Domain, error) {
	if domainID != r.domain.ID.String() {
		return graphmodel.Domain{}, schemamodel.ErrNotFound
	}
	return r.domain, nil
}

func newAuthoritativeSchemaManager(t *testing.T) (*SchemaManager, *graphservice.Module, graphmodel.Domain) {
	t.Helper()
	ctx := context.Background()
	domain := graphmodel.Domain{ID: uuid.New(), SpaceID: spacemodel.SpaceID(uuid.New())}
	graphs := graphservice.NewModule()
	if result := graphs.Init(ctx, &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init graph module: %v", result.Error)
	}
	manager := NewManager(storage.NewMemoryStore())
	manager.SetDomainSpaceResolver(fixedDomainSpaceResolver{domain: domain})
	manager.SetDomainTransactionAuthority(graphs)
	graphs.SetSchemaValidator(manager)
	return manager, graphs, domain
}

func authoritativeGraphTx(domain graphmodel.Domain, baseRevision int64) sessionmodel.GraphTransaction {
	return sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String(), Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: baseRevision}
}

func TestLegacySchemaMigrationPreservesDataAtOneAuthoritativeWatermark(t *testing.T) {
	ctx := context.Background()
	domain := graphmodel.Domain{ID: uuid.New(), SpaceID: spacemodel.SpaceID(uuid.New())}
	store := storage.NewMemoryStore()
	manager := NewManager(store)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  title: string required")); err != nil {
		t.Fatal(err)
	}
	graphs := graphservice.NewModule()
	if result := graphs.Init(ctx, &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init graph module: %v", result.Error)
	}
	tx := authoritativeGraphTx(domain, 0)
	if _, err := graphs.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Legacy"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := graphs.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatal(err)
	}
	manager.SetDomainSpaceResolver(fixedDomainSpaceResolver{domain: domain})
	manager.SetDomainTransactionAuthority(graphs)
	if err := manager.MigrateLegacyDomainSchemas(ctx); err != nil {
		t.Fatal(err)
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 2 || schemaRevision != 2 || stored.Catalog.Revision != 2 || len(stored.NodeTypes) != 1 || stored.NodeTypes[0].Name != "Document" {
		t.Fatalf("migrated authority domain=%d schema=%d value=%+v", domainRevision, schemaRevision, stored)
	}
	if err := manager.MigrateLegacyDomainSchemas(ctx); err != nil {
		t.Fatal(err)
	}
	_, domainRevision, schemaRevision, err = graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 2 || schemaRevision != 2 {
		t.Fatalf("migration replay advanced authority domain=%d schema=%d", domainRevision, schemaRevision)
	}
	expectedCatalogRevision := uint64(2)
	if revision, err := graphs.CommitDomainSchemaTransaction(ctx, domain.SpaceID.String(), stored, true, 2, &expectedCatalogRevision, "delete-before-projection"); err != nil {
		t.Fatal(err)
	} else if revision != 3 {
		t.Fatalf("delete revision=%d, want 3", revision)
	}
	if err := manager.MigrateLegacyDomainSchemas(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetDomainSchema(ctx, domain.ID); !errors.Is(err, schemamodel.ErrNotFound) {
		t.Fatalf("authoritative tombstone did not remove legacy projection: %v", err)
	}
	_, domainRevision, schemaRevision, err = graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if !errors.Is(err, schemamodel.ErrNotFound) || domainRevision != 3 || schemaRevision != 3 {
		t.Fatalf("tombstone authority err=%v domain=%d schema=%d", err, domainRevision, schemaRevision)
	}
}

func TestSchemaPlanUsesAuthoritativeDomainTransactionRevision(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  title: string required")); err != nil {
		t.Fatal(err)
	}
	current, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 1 || schemaRevision != 1 || current.Catalog.Revision != 1 {
		t.Fatalf("initial authority revisions domain=%d schema=%d catalog=%d", domainRevision, schemaRevision, current.Catalog.Revision)
	}
	base := domainRevision
	plan, err := manager.PlanSchema(ctx, domain.ID, schemaSource(domain.ID, "  title: string required\n  summary?: string"), &base)
	if err != nil {
		t.Fatal(err)
	}
	if plan.BaseRevision != 1 || !plan.Applicable {
		t.Fatalf("plan=%+v", plan)
	}

	tx := authoritativeGraphTx(domain, 1)
	if _, err := graphs.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Document"}, Properties: map[string]any{"title": "concurrent"}}); err != nil {
		t.Fatal(err)
	}
	if result, err := graphs.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatal(err)
	} else if result.CommittedRevision != 2 {
		t.Fatalf("graph commit revision=%d, want 2", result.CommittedRevision)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "stale-plan"); status.Code(err) != codes.Aborted {
		t.Fatalf("ApplySchemaPlan() error=%v, want ABORTED", err)
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 2 || schemaRevision != 1 || stored.Catalog.Revision != 1 || len(stored.NodeTypes[0].Properties) != 1 {
		t.Fatalf("stale plan exposed state: domain=%d schema=%d value=%+v", domainRevision, schemaRevision, stored)
	}
}

func TestDomainCatalogRevisionTracksAuthoritativeDomainTransaction(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  title: string required")); err != nil {
		t.Fatal(err)
	}
	tx := authoritativeGraphTx(domain, 1)
	if _, err := graphs.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Document"}, Properties: map[string]any{"title": "before catalog"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := graphs.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatal(err)
	}
	scope := DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}
	item, err := manager.CreateEmbeddingDefinition(ctx, CreateEmbeddingDefinitionInput{Scope: scope, Key: "documents", DisplayName: "Documents", IdempotencyKey: "create-documents"})
	if err != nil {
		t.Fatal(err)
	}
	if item.CreateRevision != 3 || item.UpdateRevision != 3 {
		t.Fatalf("catalog resource revisions=%d/%d, want authoritative revision 3", item.CreateRevision, item.UpdateRevision)
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 3 || schemaRevision != 3 || stored.Catalog.Revision != 3 || stored.Catalog.EmbeddingDefinitions[item.ID].ID != item.ID {
		t.Fatalf("catalog authority domain=%d schema=%d value=%+v", domainRevision, schemaRevision, stored.Catalog)
	}
}

func TestSchemaPlanCommitsCatalogDependenciesAndReplayAtOneDomainRevision(t *testing.T) {
	ctx := context.Background()
	manager, graphs, domain := newAuthoritativeSchemaManager(t)
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, schemaSource(domain.ID, "  title: string required")); err != nil {
		t.Fatal(err)
	}
	base := uint64(1)
	plan, err := manager.PlanSchema(ctx, domain.ID, schemaSource(domain.ID, "  title: string required\n  summary?: string"), &base)
	if err != nil {
		t.Fatal(err)
	}
	result, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, base, "apply-authoritative")
	if err != nil {
		t.Fatal(err)
	}
	if result.Revision != 2 {
		t.Fatalf("apply revision=%d, want 2", result.Revision)
	}
	stored, domainRevision, schemaRevision, err := graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	applied, ok := stored.Catalog.AppliedSchemaPlans[plan.ID]
	if domainRevision != 2 || schemaRevision != 2 || stored.Catalog.Revision != 2 || !ok || applied.AppliedRevision != 2 || len(stored.NodeTypes[0].Properties) != 2 {
		t.Fatalf("authoritative apply domain=%d schema=%d applied=%+v value=%+v", domainRevision, schemaRevision, applied, stored)
	}

	tx := authoritativeGraphTx(domain, 2)
	if _, err := graphs.CreateNode(ctx, tx, graphmodel.NodeInput{Labels: []string{"Document"}, Properties: map[string]any{"title": "after apply"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := graphs.CommitTransactionGraph(ctx, tx); err != nil {
		t.Fatal(err)
	}
	replayed, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, base, "apply-authoritative")
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Revision != 2 {
		t.Fatalf("replayed revision=%d, want original revision 2", replayed.Revision)
	}
	_, domainRevision, schemaRevision, err = graphs.ReadDomainSchemaTransaction(ctx, domain.SpaceID.String(), domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if domainRevision != 3 || schemaRevision != 2 {
		t.Fatalf("replay changed authority revisions domain=%d schema=%d", domainRevision, schemaRevision)
	}
}
