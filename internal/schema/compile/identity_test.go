package compile

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

func stableSchemaFixture() schema.DomainSchema {
	return schema.DomainSchema{DomainID: graph.DomainID(uuid.MustParse("11111111-1111-1111-1111-111111111111")), NodeTypes: []schema.NodeType{{Name: "Person", Labels: []string{"Person"}, Properties: []schema.FieldSpec{{Name: "display_name", Type: schema.FieldTypeString}}}}}
}

func TestAssignStableIDsBootstrapsDeterministicallyAndPreservesExplicitRename(t *testing.T) {
	first, err := AssignStableIDs(stableSchemaFixture(), nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := AssignStableIDs(stableSchemaFixture(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.NodeTypes[0].ID == uuid.Nil || first.NodeTypes[0].Properties[0].ID == uuid.Nil {
		t.Fatalf("missing stable ids: %#v", first.NodeTypes[0])
	}
	if first.NodeTypes[0].ID != second.NodeTypes[0].ID || first.NodeTypes[0].Properties[0].ID != second.NodeTypes[0].Properties[0].ID {
		t.Fatal("bootstrap IDs are not deterministic")
	}

	renamed := stableSchemaFixture()
	renamed.NodeTypes[0].Name = "Contact"
	renamed.NodeTypes[0].PreviousNames = []string{"Person"}
	renamed.NodeTypes[0].Properties[0].Name = "name"
	renamed.NodeTypes[0].Properties[0].PreviousNames = []string{"display_name"}
	renamed, err = AssignStableIDs(renamed, &first)
	if err != nil {
		t.Fatal(err)
	}
	if renamed.NodeTypes[0].ID != first.NodeTypes[0].ID || renamed.NodeTypes[0].Properties[0].ID != first.NodeTypes[0].Properties[0].ID {
		t.Fatal("explicit rename did not preserve stable IDs")
	}
}

func TestAssignStableIDsRejectsAmbiguousRename(t *testing.T) {
	previous := stableSchemaFixture()
	previous.NodeTypes = append(previous.NodeTypes, schema.NodeType{Name: "Account", Labels: []string{"Account"}})
	previous, err := AssignStableIDs(previous, nil)
	if err != nil {
		t.Fatal(err)
	}
	current := stableSchemaFixture()
	current.NodeTypes = []schema.NodeType{{Name: "Party", PreviousNames: []string{"Person", "Account"}, Labels: []string{"Party"}}}
	if _, err := AssignStableIDs(current, &previous); !errors.Is(err, ErrAmbiguousSchemaIdentity) {
		t.Fatalf("error = %v", err)
	}
}

func TestResolveNodeFieldRejectsAmbiguousConcreteBinding(t *testing.T) {
	value := stableSchemaFixture()
	value.NodeTypes = append(value.NodeTypes, schema.NodeType{Name: "Employee", Labels: []string{"Employee"}, Properties: []schema.FieldSpec{{Name: "display_name", Type: schema.FieldTypeString}}})
	compiled, err := Compile(value)
	if err != nil {
		t.Fatal(err)
	}
	node := graph.Node{ID: graph.NodeID(uuid.MustParse("22222222-2222-2222-2222-222222222222")), Labels: []string{"Person", "Employee"}}
	if _, _, err := ResolveNodeField(compiled, node, "properties", "display_name"); !errors.Is(err, ErrAmbiguousFieldBinding) {
		t.Fatalf("error = %v", err)
	}
}

func TestResolveEdgeFieldUsesStableDeclaredIdentityAndRejectsAmbiguity(t *testing.T) {
	value := stableSchemaFixture()
	value.EdgeTypes = []schema.EdgeType{
		{Name: "Authored", Labels: []string{"AUTHORED"}, Properties: []schema.FieldSpec{{Name: "weight", Type: schema.FieldTypeFloat}}},
		{Name: "Reviewed", Labels: []string{"REVIEWED"}, Properties: []schema.FieldSpec{{Name: "weight", Type: schema.FieldTypeFloat}}},
	}
	compiled, err := Compile(value)
	if err != nil {
		t.Fatal(err)
	}
	edge := graph.Edge{ID: graph.EdgeID(uuid.MustParse("33333333-3333-3333-3333-333333333333")), Labels: []string{"AUTHORED"}}
	binding, declared, err := ResolveEdgeField(compiled, edge, "properties", "weight")
	if err != nil || !declared || binding.FieldID != compiled.Schema.EdgeTypes[0].Properties[0].ID {
		t.Fatalf("binding=%+v declared=%v err=%v", binding, declared, err)
	}
	edge.Labels = []string{"AUTHORED", "REVIEWED"}
	if _, _, err := ResolveEdgeField(compiled, edge, "properties", "weight"); !errors.Is(err, ErrAmbiguousFieldBinding) {
		t.Fatalf("ambiguous edge error=%v", err)
	}
}
