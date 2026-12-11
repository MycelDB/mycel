package service

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

func TestBuildManagedEmbeddingInputPreservesSingleTextAndOrdersMultipleFields(t *testing.T) {
	owner := embeddingmodel.Owner{EntityKind: derivedmodel.EntityKindNode, EntityID: uuid.NewString()}
	versionID := definitionmodel.VersionID(uuid.NewString())
	first := definitionmodel.FieldBinding{BindingID: "b", OutputName: "title", Order: 0, Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.title", Cardinality: definitionmodel.SourceSingle, Required: true}}
	second := definitionmodel.FieldBinding{BindingID: "a", OutputName: "body", Order: 1, Source: definitionmodel.SourceSelector{ValueKind: definitionmodel.SourceDynamicPath, DynamicPath: "payload.body", Cardinality: definitionmodel.SourceSingle, Required: true}}
	work := WorkEvidence{Owner: owner, DefinitionVersionID: versionID}
	titleRef, err := sourceRef(owner, first.Source)
	if err != nil {
		t.Fatal(err)
	}
	bodyRef, err := sourceRef(owner, second.Source)
	if err != nil {
		t.Fatal(err)
	}

	single, err := BuildManagedEmbeddingInput(definitionmodel.Version{ID: versionID, FieldBindings: []definitionmodel.FieldBinding{first}}, work, []SourceValue{{Ref: titleRef, Value: "exact source text"}})
	if err != nil || single != "exact source text" {
		t.Fatalf("single managed input = %q, %v", single, err)
	}
	multiple, err := BuildManagedEmbeddingInput(definitionmodel.Version{ID: versionID, FieldBindings: []definitionmodel.FieldBinding{second, first}}, work, []SourceValue{{Ref: bodyRef, Value: "body"}, {Ref: titleRef, Value: "title"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(multiple, `"version":1`) || strings.Index(multiple, `"name":"title"`) > strings.Index(multiple, `"name":"body"`) {
		t.Fatalf("multiple managed input is not definition ordered: %s", multiple)
	}
}
