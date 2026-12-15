package compile

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

var ErrAmbiguousFieldBinding = errors.New("ambiguous stable field binding")

type FieldBinding struct {
	EntityTypeID uuid.UUID
	FieldID      uuid.UUID
	Namespace    string
	Name         string
}

type CompiledSchema struct {
	Schema                schema.DomainSchema
	Hash                  string
	NodeTypesByID         map[uuid.UUID]*schema.NodeType
	NodeTypesByName       map[string]*schema.NodeType
	NodeTypesByLabel      map[string][]*schema.NodeType
	NodeTypesByRecordType map[string]*schema.NodeType
	EdgeTypesByID         map[uuid.UUID]*schema.EdgeType
	EdgeTypesByLabel      map[string][]*schema.EdgeType
	FieldsByID            map[uuid.UUID]FieldBinding
	IndexesByName         map[string]*schema.IndexDefinition
}

func Compile(value schema.DomainSchema) (*CompiledSchema, error) {
	var err error
	value, err = AssignStableIDs(value.Normalize(), nil)
	if err != nil {
		return nil, err
	}
	if err := schema.Validate(value); err != nil {
		return nil, err
	}
	out := &CompiledSchema{Schema: value, Hash: Hash(value), NodeTypesByID: map[uuid.UUID]*schema.NodeType{}, NodeTypesByName: map[string]*schema.NodeType{}, NodeTypesByLabel: map[string][]*schema.NodeType{}, NodeTypesByRecordType: map[string]*schema.NodeType{}, EdgeTypesByID: map[uuid.UUID]*schema.EdgeType{}, EdgeTypesByLabel: map[string][]*schema.EdgeType{}, FieldsByID: map[uuid.UUID]FieldBinding{}, IndexesByName: map[string]*schema.IndexDefinition{}}
	for i := range out.Schema.NodeTypes {
		nt := &out.Schema.NodeTypes[i]
		out.NodeTypesByID[nt.ID] = nt
		out.NodeTypesByName[nt.Name] = nt
		indexFields(out.FieldsByID, nt.ID, "properties", nt.Properties)
		indexFields(out.FieldsByID, nt.ID, "payload", nt.Payload)
		indexFields(out.FieldsByID, nt.ID, "meta", nt.Meta)
		for _, label := range nt.Labels {
			label = strings.TrimSpace(label)
			if label != "" {
				out.NodeTypesByLabel[label] = append(out.NodeTypesByLabel[label], nt)
			}
		}
		if rt, ok := recordTypeValue(nt.Properties); ok {
			out.NodeTypesByRecordType[rt] = nt
		}
	}
	for i := range out.Schema.EdgeTypes {
		et := &out.Schema.EdgeTypes[i]
		out.EdgeTypesByID[et.ID] = et
		indexFields(out.FieldsByID, et.ID, "properties", et.Properties)
		indexFields(out.FieldsByID, et.ID, "payload", et.Payload)
		indexFields(out.FieldsByID, et.ID, "meta", et.Meta)
		for _, label := range et.Labels {
			label = strings.TrimSpace(label)
			if label != "" {
				out.EdgeTypesByLabel[label] = append(out.EdgeTypesByLabel[label], et)
			}
		}
	}
	for i := range out.Schema.Indexes {
		idx := &out.Schema.Indexes[i]
		out.IndexesByName[idx.Name] = idx
	}
	return out, nil
}

func indexFields(index map[uuid.UUID]FieldBinding, entityTypeID uuid.UUID, namespace string, fields []schema.FieldSpec) {
	for _, field := range fields {
		index[field.ID] = FieldBinding{EntityTypeID: entityTypeID, FieldID: field.ID, Namespace: namespace, Name: field.Name}
	}
}

// ResolveNodeField resolves a public name to one stable field identity for the
// concrete node. No match means the value is permissive/dynamic. Multiple
// distinct matches fail rather than guessing by label or declaration order.
func ResolveNodeField(c *CompiledSchema, node graph.Node, namespace, name string) (FieldBinding, bool, error) {
	if c == nil {
		return FieldBinding{}, false, nil
	}
	matches := NodeTypesFor(c, node)
	bindings := map[uuid.UUID]FieldBinding{}
	for _, nodeType := range matches {
		for _, field := range fieldsForNamespace(*nodeType, namespace) {
			if field.Name == name {
				bindings[field.ID] = FieldBinding{EntityTypeID: nodeType.ID, FieldID: field.ID, Namespace: namespace, Name: name}
			}
		}
	}
	if len(bindings) == 0 {
		return FieldBinding{}, false, nil
	}
	if len(bindings) > 1 {
		return FieldBinding{}, false, fmt.Errorf("%w: node %s namespace %s name %s", ErrAmbiguousFieldBinding, node.ID, namespace, name)
	}
	for _, binding := range bindings {
		return binding, true, nil
	}
	return FieldBinding{}, false, nil
}

// ResolveEdgeField resolves a public name to one stable field identity for the
// concrete edge. Multiple matching edge declarations fail closed.
func ResolveEdgeField(c *CompiledSchema, edge graph.Edge, namespace, name string) (FieldBinding, bool, error) {
	if c == nil {
		return FieldBinding{}, false, nil
	}
	bindings := map[uuid.UUID]FieldBinding{}
	for _, label := range edge.Labels {
		for _, edgeType := range c.EdgeTypesByLabel[label] {
			for _, field := range edgeFieldsForNamespace(*edgeType, namespace) {
				if field.Name == name {
					bindings[field.ID] = FieldBinding{EntityTypeID: edgeType.ID, FieldID: field.ID, Namespace: namespace, Name: name}
				}
			}
		}
	}
	if len(bindings) == 0 {
		return FieldBinding{}, false, nil
	}
	if len(bindings) > 1 {
		return FieldBinding{}, false, fmt.Errorf("%w: edge %s namespace %s name %s", ErrAmbiguousFieldBinding, edge.ID, namespace, name)
	}
	for _, binding := range bindings {
		return binding, true, nil
	}
	return FieldBinding{}, false, nil
}

func fieldsForNamespace(nodeType schema.NodeType, namespace string) []schema.FieldSpec {
	switch namespace {
	case "properties":
		return nodeType.Properties
	case "payload":
		return nodeType.Payload
	case "meta":
		return nodeType.Meta
	default:
		return nil
	}
}

func edgeFieldsForNamespace(edgeType schema.EdgeType, namespace string) []schema.FieldSpec {
	switch namespace {
	case "properties":
		return edgeType.Properties
	case "payload":
		return edgeType.Payload
	case "meta":
		return edgeType.Meta
	default:
		return nil
	}
}

func Hash(value schema.DomainSchema) string {
	value = value.Normalize()
	if assigned, err := AssignStableIDs(value, nil); err == nil {
		value = assigned
	}
	data, _ := json.Marshal(value)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
func SourceHash(source string) string {
	sum := sha256.Sum256([]byte(source))
	return hex.EncodeToString(sum[:])
}

func recordTypeValue(fields []schema.FieldSpec) (string, bool) {
	for _, f := range fields {
		if f.Name == "record_type" && f.Type == schema.FieldTypeEnum && len(f.EnumValues) == 1 {
			return f.EnumValues[0], true
		}
	}
	return "", false
}

func NodeTypesFor(c *CompiledSchema, node graph.Node) []*schema.NodeType {
	if c == nil {
		return nil
	}
	seen := map[string]bool{}
	var out []*schema.NodeType
	if rt, ok := graph.Property(node, "record_type"); ok {
		if s, ok := rt.(string); ok {
			if nt := c.NodeTypesByRecordType[s]; nt != nil {
				out = append(out, nt)
				seen[nt.Name] = true
			}
		}
	}
	for _, label := range node.Labels {
		for _, nt := range c.NodeTypesByLabel[label] {
			if !seen[nt.Name] {
				out = append(out, nt)
				seen[nt.Name] = true
			}
		}
	}
	return out
}
