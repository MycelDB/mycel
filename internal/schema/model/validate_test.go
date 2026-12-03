package model

import (
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

func TestValidateRejectsDuplicateTypeNames(t *testing.T) {
	s := DomainSchema{DomainID: uuid.New(), Mode: SchemaModeStrict, NodeTypes: []NodeType{{Name: "Person"}, {Name: "Person"}}}
	if err := Validate(s); err == nil {
		t.Fatalf("expected duplicate node type error")
	}
}

func TestValidateRejectsInvalidFieldType(t *testing.T) {
	s := DomainSchema{DomainID: uuid.New(), Mode: SchemaModeStrict, NodeTypes: []NodeType{{Name: "Person", Properties: []FieldSpec{{Name: "age", Type: FieldType("integer")}}}}}
	if err := Validate(s); err == nil {
		t.Fatalf("expected invalid field type error")
	}
}

func TestValidateRejectsNegativeSemanticDirtyCooldown(t *testing.T) {
	s := DomainSchema{DomainID: uuid.New(), Mode: SchemaModeStrict, NodeTypes: []NodeType{{Name: "Doc", Labels: []string{"doc"}, Indexing: IndexPolicy{Semantic: true, SemanticDirtyCooldown: -time.Second}}}}
	if err := Validate(s); err == nil {
		t.Fatalf("expected negative semantic dirty cooldown error")
	}
}

func TestDomainCatalogNormalizeMigratesPreLeaseRunningBackfill(t *testing.T) {
	action := SchemaBackfillAction{ID: "action-1", PlanID: "plan-1", Kind: SchemaBackfillDynamicField, Target: catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, DynamicPath: "properties.summary", State: SchemaBackfillRunning, CreateRevision: 1, UpdateRevision: 2}
	catalog := (DomainCatalog{BackfillActions: map[string]SchemaBackfillAction{action.ID: action}}).Normalize()
	migrated := catalog.BackfillActions[action.ID]
	if migrated.State != SchemaBackfillFailed || migrated.Diagnostic == "" || migrated.LeaseGeneration != 0 || migrated.LeaseOwner != "" {
		t.Fatalf("migrated action=%+v", migrated)
	}
}

func TestValidateRejectsUnknownEndpointType(t *testing.T) {
	s := DomainSchema{DomainID: uuid.New(), Mode: SchemaModeStrict, NodeTypes: []NodeType{{Name: "Person", Labels: []string{"Person"}}}, EdgeTypes: []EdgeType{{Name: "Knows", Labels: []string{"KNOWS"}, From: EndpointSpec{NodeTypes: []string{"Person"}}, To: EndpointSpec{NodeTypes: []string{"Missing"}}}}}
	if err := Validate(s); err == nil {
		t.Fatalf("expected unknown endpoint type error")
	}
}
