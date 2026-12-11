package app

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	derived "github.com/myceldb/mycel/internal/derived/model"
	graphmodel "github.com/myceldb/mycel/internal/graph/model"
	graphservice "github.com/myceldb/mycel/internal/graph/service"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	schemaservice "github.com/myceldb/mycel/internal/schema/service"
	"github.com/myceldb/mycel/internal/schema/storage"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
	spacemodel "github.com/myceldb/mycel/internal/space/model"
)

type schemaBackfillTestDomainResolver struct {
	domain graphmodel.Domain
}

func (r schemaBackfillTestDomainResolver) GetDomain(_ context.Context, domainID string) (graphmodel.Domain, error) {
	if domainID != r.domain.ID.String() {
		return graphmodel.Domain{}, schemamodel.ErrNotFound
	}
	return r.domain, nil
}

func TestSchemaBackfillCheckpointUsesFixedSnapshotLease(t *testing.T) {
	ctx := context.Background()
	graphModule := graphservice.NewModule()
	if result := graphModule.Init(ctx, &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init graph: %v", result.Error)
	}

	scope := schemaservice.DomainCatalogScope{SpaceID: uuid.NewString(), DomainID: uuid.New()}
	executor := schemaBackfillGraphExecutor{graph: graphModule}
	createdAt := time.Now().UTC().Add(-schemaBackfillSnapshotLease - time.Second)
	raw, err := encodeSchemaBackfillCheckpoint(schemaBackfillCheckpoint{EntityKind: "node", Transaction: "expired-snapshot", BaseRevision: 0, SnapshotCreatedAt: createdAt})
	if err != nil {
		t.Fatal(err)
	}
	refreshed, err := executor.decodeCheckpoint(context.Background(), scope, raw, "node")
	if err != nil {
		t.Fatal(err)
	}
	if refreshed.Transaction == "expired-snapshot" || !refreshed.SnapshotCreatedAt.After(createdAt) {
		t.Fatalf("expired checkpoint was not replaced: %+v", refreshed)
	}
	stableRaw, err := encodeSchemaBackfillCheckpoint(refreshed)
	if err != nil {
		t.Fatal(err)
	}
	stable, err := executor.decodeCheckpoint(context.Background(), scope, stableRaw, "node")
	if err != nil {
		t.Fatal(err)
	}
	if stable.Transaction != refreshed.Transaction || !stable.SnapshotCreatedAt.Equal(refreshed.SnapshotCreatedAt) {
		t.Fatalf("snapshot lease was extended during decode: first=%+v second=%+v", refreshed, stable)
	}
}

func TestSchemaBackfillGraphExecutorPromotesDynamicCanonicalField(t *testing.T) {
	ctx := context.Background()
	domain := graphmodel.Domain{ID: uuid.New(), SpaceID: spacemodel.SpaceID(uuid.New())}
	graphs := graphservice.NewModule()
	if result := graphs.Init(ctx, &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init graph: %v", result.Error)
	}
	manager := schemaservice.NewManager(storage.NewMemoryStore())
	manager.SetDomainSpaceResolver(schemaBackfillTestDomainResolver{domain: domain})
	manager.SetDomainTransactionAuthority(graphs)
	graphs.SetSchemaValidator(manager)
	initial := "schema \"Fixture\" version \"1\" mode permissive domain " + domain.ID.String() + "\nnode Document {\n  body?: string\n}"
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, initial); err != nil {
		t.Fatal(err)
	}
	createTx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String(), Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: 1}
	node, err := graphs.CreateNode(ctx, createTx, graphmodel.NodeInput{Labels: []string{"Document"}, Properties: map[string]any{"summary": "promote me"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := graphs.CommitTransactionGraph(ctx, createTx); err != nil {
		t.Fatal(err)
	}
	dynamicRef := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: node.ID.String(), Kind: derived.DataKindProperty, DynamicPath: "summary"}
	initialReadTx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: 2}
	initialStored, err := graphs.GetNode(ctx, initialReadTx, node.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := initialStored.CanonicalFields[dynamicRef.Key()]; !ok {
		t.Fatalf("created node canonical fields=%+v", initialStored.CanonicalFields)
	}
	plannedSource := "schema \"Fixture\" version \"2\" mode permissive domain " + domain.ID.String() + "\nnode Document {\n  body?: string\n  summary?: string promote properties.summary backfill\n}"
	base := uint64(2)
	plan, err := manager.PlanSchema(ctx, domain.ID, plannedSource, &base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "promote-summary"); err != nil {
		t.Fatal(err)
	}
	scope := schemaservice.DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}
	actions, err := manager.ListSchemaBackfillActions(ctx, scope, schemamodel.SchemaBackfillPending)
	if err != nil || len(actions) != 1 {
		t.Fatalf("actions=%+v err=%v", actions, err)
	}
	value, err := manager.GetDomainSchema(ctx, domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	executor := schemaBackfillGraphExecutor{graph: graphs}
	result, err := executor.ExecuteSchemaBackfill(ctx, schemaservice.SchemaBackfillExecutionInput{Scope: scope, Schema: value, Action: actions[0], BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Complete || result.ProcessedDelta != 1 || result.Checkpoint == "" {
		t.Fatalf("execution result=%+v", result)
	}
	revision, err := graphs.CurrentDomainRevision(ctx, scope.SpaceID, scope.DomainID.String())
	if err != nil {
		t.Fatal(err)
	}
	readTx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: revision}
	stored, err := graphs.GetNode(ctx, readTx, node.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	fieldID := actions[0].Target.VersionID
	stableRef := derived.DataRef{EntityKind: derived.EntityKindNode, EntityID: node.ID.String(), Kind: derived.DataKindProperty, FieldID: fieldID}
	if stored.Properties["summary"] != "promote me" {
		t.Fatalf("stored properties=%+v", stored.Properties)
	}
	if _, ok := stored.CanonicalFields[stableRef.Key()]; !ok {
		t.Fatalf("stable canonical field missing: %+v", stored.CanonicalFields)
	}
	if _, ok := stored.CanonicalFields[dynamicRef.Key()]; ok {
		t.Fatalf("dynamic canonical field remains after promotion: %+v", stored.CanonicalFields)
	}
}

func TestSchemaBackfillGraphExecutorPromotesDynamicCanonicalEdgeField(t *testing.T) {
	ctx := context.Background()
	domain := graphmodel.Domain{ID: uuid.New(), SpaceID: spacemodel.SpaceID(uuid.New())}
	graphs := graphservice.NewModule()
	if result := graphs.Init(ctx, &runtimetest.Runtime{Config: runtimetest.Config{DataDir: t.TempDir()}, LoggerValue: slog.Default()}); !result.OK {
		t.Fatalf("init graph: %v", result.Error)
	}
	manager := schemaservice.NewManager(storage.NewMemoryStore())
	manager.SetDomainSpaceResolver(schemaBackfillTestDomainResolver{domain: domain})
	manager.SetDomainTransactionAuthority(graphs)
	graphs.SetSchemaValidator(manager)
	initial := "schema \"Fixture\" version \"1\" mode permissive domain " + domain.ID.String() + "\nnode Person {\n  name?: string\n}\nedge knows from Person to Person"
	if err := manager.PutDomainSchemaGWL(ctx, domain.ID, initial); err != nil {
		t.Fatal(err)
	}
	createTx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: domain.SpaceID.String(), DomainID: domain.ID.String(), Mode: sessionmodel.TransactionModeReadWrite, State: sessionmodel.TransactionStateActive, BaseRevision: 1}
	from, err := graphs.CreateNode(ctx, createTx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"name": "Ada"}})
	if err != nil {
		t.Fatal(err)
	}
	to, err := graphs.CreateNode(ctx, createTx, graphmodel.NodeInput{Labels: []string{"Person"}, Properties: map[string]any{"name": "Charles"}})
	if err != nil {
		t.Fatal(err)
	}
	edge, err := graphs.CreateEdge(ctx, createTx, graphmodel.EdgeInput{FromNodeID: from.ID.String(), ToNodeID: to.ID.String(), Labels: []string{"knows"}, Properties: map[string]any{"confidence": 0.75}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := graphs.CommitTransactionGraph(ctx, createTx); err != nil {
		t.Fatal(err)
	}
	dynamicRef := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: edge.ID.String(), Kind: derived.DataKindProperty, DynamicPath: "confidence"}
	plannedSource := "schema \"Fixture\" version \"2\" mode permissive domain " + domain.ID.String() + "\nnode Person {\n  name?: string\n}\nedge knows from Person to Person {\n  confidence?: float promote properties.confidence backfill\n}"
	base := uint64(2)
	plan, err := manager.PlanSchema(ctx, domain.ID, plannedSource, &base)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ApplySchemaPlan(ctx, domain.ID, plan.ID, plan.StructuralFingerprint, plan.BaseRevision, "promote-confidence"); err != nil {
		t.Fatal(err)
	}
	scope := schemaservice.DomainCatalogScope{SpaceID: domain.SpaceID.String(), DomainID: domain.ID}
	actions, err := manager.ListSchemaBackfillActions(ctx, scope, schemamodel.SchemaBackfillPending)
	if err != nil || len(actions) != 1 {
		t.Fatalf("actions=%+v err=%v", actions, err)
	}
	value, err := manager.GetDomainSchema(ctx, domain.ID)
	if err != nil {
		t.Fatal(err)
	}
	executor := schemaBackfillGraphExecutor{graph: graphs}
	result, err := executor.ExecuteSchemaBackfill(ctx, schemaservice.SchemaBackfillExecutionInput{Scope: scope, Schema: value, Action: actions[0], BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}
	if !result.Complete || result.ProcessedDelta != 1 {
		t.Fatalf("execution result=%+v", result)
	}
	revision, err := graphs.CurrentDomainRevision(ctx, scope.SpaceID, scope.DomainID.String())
	if err != nil {
		t.Fatal(err)
	}
	readTx := sessionmodel.GraphTransaction{ID: uuid.NewString(), SpaceID: scope.SpaceID, DomainID: scope.DomainID.String(), Mode: sessionmodel.TransactionModeReadOnly, State: sessionmodel.TransactionStateActive, BaseRevision: revision}
	stored, err := graphs.GetEdge(ctx, readTx, edge.ID.String())
	if err != nil {
		t.Fatal(err)
	}
	stableRef := derived.DataRef{EntityKind: derived.EntityKindEdge, EntityID: edge.ID.String(), Kind: derived.DataKindProperty, FieldID: actions[0].Target.VersionID}
	if stored.Properties["confidence"] != 0.75 {
		t.Fatalf("stored properties=%+v", stored.Properties)
	}
	if _, ok := stored.CanonicalFields[stableRef.Key()]; !ok {
		t.Fatalf("stable canonical field missing: %+v", stored.CanonicalFields)
	}
	if _, ok := stored.CanonicalFields[dynamicRef.Key()]; ok {
		t.Fatalf("dynamic canonical field remains after promotion: %+v", stored.CanonicalFields)
	}
}
