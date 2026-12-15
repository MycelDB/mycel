package compile

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

var (
	stableSchemaIdentityNamespace = uuid.MustParse("ed47eb92-ff11-5d3d-9a4e-efdadfbfdf7c")
	ErrAmbiguousSchemaIdentity    = errors.New("ambiguous stable schema identity")
)

// AssignStableIDs fills missing entity-type and field identities. Existing IDs
// are retained through unchanged names or explicit PreviousNames. Any update
// that could map one declaration to multiple previous declarations fails.
func AssignStableIDs(value schema.DomainSchema, previous *schema.DomainSchema) (schema.DomainSchema, error) {
	value = value.Normalize()
	var old schema.DomainSchema
	if previous != nil {
		old = previous.Normalize()
	}
	usedTypes := map[uuid.UUID]string{}
	usedFields := map[uuid.UUID]string{}
	for i := range value.NodeTypes {
		current := &value.NodeTypes[i]
		matches := matchingNodeTypesByIdentity(*current, old.NodeTypes)
		id, err := selectStableID(current.ID, matches, stableID(value.DomainID, "node", current.Name))
		if err != nil {
			return schema.DomainSchema{}, fmt.Errorf("node type %q: %w", current.Name, err)
		}
		current.ID = id
		if owner, ok := usedTypes[id]; ok {
			return schema.DomainSchema{}, fmt.Errorf("node type %q and %q: %w", owner, current.Name, ErrAmbiguousSchemaIdentity)
		}
		usedTypes[id] = current.Name
		if err := assignFieldIDs(value.DomainID, "node", id, "properties", current.Properties, fieldsFromNode(matches, func(item schema.NodeType) []schema.FieldSpec { return item.Properties }), usedFields); err != nil {
			return schema.DomainSchema{}, fmt.Errorf("node type %q properties: %w", current.Name, err)
		}
		if err := assignFieldIDs(value.DomainID, "node", id, "payload", current.Payload, fieldsFromNode(matches, func(item schema.NodeType) []schema.FieldSpec { return item.Payload }), usedFields); err != nil {
			return schema.DomainSchema{}, fmt.Errorf("node type %q payload: %w", current.Name, err)
		}
		if err := assignFieldIDs(value.DomainID, "node", id, "meta", current.Meta, fieldsFromNode(matches, func(item schema.NodeType) []schema.FieldSpec { return item.Meta }), usedFields); err != nil {
			return schema.DomainSchema{}, fmt.Errorf("node type %q meta: %w", current.Name, err)
		}
	}
	for i := range value.EdgeTypes {
		current := &value.EdgeTypes[i]
		matches := matchingEdgeTypesByIdentity(*current, old.EdgeTypes)
		id, err := selectEdgeStableID(current.ID, matches, stableID(value.DomainID, "edge", current.Name))
		if err != nil {
			return schema.DomainSchema{}, fmt.Errorf("edge type %q: %w", current.Name, err)
		}
		current.ID = id
		if owner, ok := usedTypes[id]; ok {
			return schema.DomainSchema{}, fmt.Errorf("entity types %q and %q: %w", owner, current.Name, ErrAmbiguousSchemaIdentity)
		}
		usedTypes[id] = current.Name
		if err := assignFieldIDs(value.DomainID, "edge", id, "properties", current.Properties, fieldsFromEdge(matches, func(item schema.EdgeType) []schema.FieldSpec { return item.Properties }), usedFields); err != nil {
			return schema.DomainSchema{}, fmt.Errorf("edge type %q properties: %w", current.Name, err)
		}
		if err := assignFieldIDs(value.DomainID, "edge", id, "payload", current.Payload, fieldsFromEdge(matches, func(item schema.EdgeType) []schema.FieldSpec { return item.Payload }), usedFields); err != nil {
			return schema.DomainSchema{}, fmt.Errorf("edge type %q payload: %w", current.Name, err)
		}
		if err := assignFieldIDs(value.DomainID, "edge", id, "meta", current.Meta, fieldsFromEdge(matches, func(item schema.EdgeType) []schema.FieldSpec { return item.Meta }), usedFields); err != nil {
			return schema.DomainSchema{}, fmt.Errorf("edge type %q meta: %w", current.Name, err)
		}
	}
	return value, nil
}

func assignFieldIDs(domainID graph.DomainID, entityKind string, typeID uuid.UUID, namespace string, fields []schema.FieldSpec, previous []schema.FieldSpec, used map[uuid.UUID]string) error {
	for i := range fields {
		field := &fields[i]
		matches := matchingFieldsByIdentity(*field, previous)
		id, err := selectFieldStableID(field.ID, matches, stableID(domainID, entityKind, typeID.String(), namespace, field.Name))
		if err != nil {
			return fmt.Errorf("field %q: %w", field.Name, err)
		}
		field.ID = id
		owner := entityKind + ":" + typeID.String() + ":" + namespace + ":" + field.Name
		if existing, ok := used[id]; ok {
			return fmt.Errorf("fields %q and %q: %w", existing, owner, ErrAmbiguousSchemaIdentity)
		}
		used[id] = owner
	}
	return nil
}

func stableID(domainID graph.DomainID, parts ...string) uuid.UUID {
	values := append([]string{"myceldb-schema-id-v1", domainID.String()}, parts...)
	return uuid.NewSHA1(stableSchemaIdentityNamespace, []byte(strings.Join(values, "\x00")))
}

func selectStableID(explicit uuid.UUID, matches []schema.NodeType, fallback uuid.UUID) (uuid.UUID, error) {
	ids := map[uuid.UUID]bool{}
	for _, match := range matches {
		if match.ID != uuid.Nil {
			ids[match.ID] = true
		}
	}
	return chooseID(explicit, ids, fallback)
}

func selectEdgeStableID(explicit uuid.UUID, matches []schema.EdgeType, fallback uuid.UUID) (uuid.UUID, error) {
	ids := map[uuid.UUID]bool{}
	for _, match := range matches {
		if match.ID != uuid.Nil {
			ids[match.ID] = true
		}
	}
	return chooseID(explicit, ids, fallback)
}

func selectFieldStableID(explicit uuid.UUID, matches []schema.FieldSpec, fallback uuid.UUID) (uuid.UUID, error) {
	ids := map[uuid.UUID]bool{}
	for _, match := range matches {
		if match.ID != uuid.Nil {
			ids[match.ID] = true
		}
	}
	return chooseID(explicit, ids, fallback)
}

func chooseID(explicit uuid.UUID, matches map[uuid.UUID]bool, fallback uuid.UUID) (uuid.UUID, error) {
	if explicit != uuid.Nil {
		if len(matches) > 0 && !matches[explicit] {
			return uuid.Nil, ErrAmbiguousSchemaIdentity
		}
		return explicit, nil
	}
	if len(matches) > 1 {
		return uuid.Nil, ErrAmbiguousSchemaIdentity
	}
	for id := range matches {
		return id, nil
	}
	return fallback, nil
}

func matchingNodeTypesByIdentity(current schema.NodeType, previous []schema.NodeType) []schema.NodeType {
	out := make([]schema.NodeType, 0, 1)
	for _, item := range previous {
		if identityMatches(current.ID, current.Name, current.PreviousNames, item.ID, item.Name) {
			out = append(out, item)
		}
	}
	return out
}

func matchingEdgeTypesByIdentity(current schema.EdgeType, previous []schema.EdgeType) []schema.EdgeType {
	out := make([]schema.EdgeType, 0, 1)
	for _, item := range previous {
		if identityMatches(current.ID, current.Name, current.PreviousNames, item.ID, item.Name) {
			out = append(out, item)
		}
	}
	return out
}

func matchingFieldsByIdentity(current schema.FieldSpec, previous []schema.FieldSpec) []schema.FieldSpec {
	out := make([]schema.FieldSpec, 0, 1)
	for _, item := range previous {
		if identityMatches(current.ID, current.Name, current.PreviousNames, item.ID, item.Name) {
			out = append(out, item)
		}
	}
	return out
}

func identityMatches(currentID uuid.UUID, currentName string, previousNames []string, oldID uuid.UUID, oldName string) bool {
	if currentID != uuid.Nil && oldID == currentID {
		return true
	}
	if currentName == oldName {
		return true
	}
	for _, name := range previousNames {
		if name == oldName {
			return true
		}
	}
	return false
}

func fieldsFromNode(matches []schema.NodeType, selectFields func(schema.NodeType) []schema.FieldSpec) []schema.FieldSpec {
	var out []schema.FieldSpec
	for _, item := range matches {
		out = append(out, selectFields(item)...)
	}
	return out
}

func fieldsFromEdge(matches []schema.EdgeType, selectFields func(schema.EdgeType) []schema.FieldSpec) []schema.FieldSpec {
	var out []schema.FieldSpec
	for _, item := range matches {
		out = append(out, selectFields(item)...)
	}
	return out
}
