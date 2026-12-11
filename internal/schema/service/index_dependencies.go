package service

import (
	"sort"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
)

var schemaIndexNamespace = uuid.MustParse("d0a6c326-41f5-5d69-ae6c-a960ae4c12df")

// compileAffectedIndexes records every schema index whose structural contract
// depends on a stable field or analyzer version. The map is persisted in the
// authoritative domain aggregate and is rebuilt on every schema/catalog commit.
func compileAffectedIndexes(value schema.DomainSchema) map[string][]catalogmodel.ResourceIdentity {
	value = value.Normalize()
	out := map[string][]catalogmodel.ResourceIdentity{}
	for _, index := range value.Indexes {
		entityID, field, ok := indexedSchemaField(value, index)
		if !ok {
			continue
		}
		identity := catalogmodel.ResourceIdentity{
			ResourceType: "schema_index",
			ResourceID:   uuid.NewSHA1(schemaIndexNamespace, []byte(value.DomainID.String()+"\x00"+index.Name)).String(),
			VersionID:    catalogDigest(index),
			DomainID:     value.DomainID.String(),
		}
		fieldIdentity := catalogmodel.ResourceIdentity{ResourceType: "schema_field", ResourceID: entityID.String(), VersionID: field.ID.String(), DomainID: value.DomainID.String()}
		appendAffectedIndex(out, schemaDependencyIdentityKey(fieldIdentity), identity)
		analyzerVersionID := strings.TrimSpace(field.AnalyzerVersionID)
		if analyzerVersionID == "" {
			analyzerVersionID = strings.TrimSpace(value.Defaults.AnalyzerVersionID)
		}
		if analyzerVersionID != "" {
			analyzerIdentity := catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", VersionID: analyzerVersionID, DomainID: value.DomainID.String()}
			appendAffectedIndex(out, schemaDependencyIdentityKey(analyzerIdentity), identity)
		}
	}
	for key := range out {
		sort.Slice(out[key], func(i, j int) bool {
			return schemaDependencyIdentityKey(out[key][i]) < schemaDependencyIdentityKey(out[key][j])
		})
	}
	return out
}

func indexedSchemaField(value schema.DomainSchema, index schema.IndexDefinition) (uuid.UUID, schema.FieldSpec, bool) {
	switch index.TargetKind {
	case schema.IndexTargetNode:
		for _, entity := range value.NodeTypes {
			if entity.Name != index.TargetType {
				continue
			}
			for _, field := range schemaFieldsForNamespace(entity.Properties, entity.Payload, entity.Meta, index.Field.Namespace) {
				if field.Name == index.Field.Name {
					return entity.ID, field, true
				}
			}
		}
	case schema.IndexTargetEdge:
		for _, entity := range value.EdgeTypes {
			if entity.Name != index.TargetType {
				continue
			}
			for _, field := range schemaFieldsForNamespace(entity.Properties, entity.Payload, entity.Meta, index.Field.Namespace) {
				if field.Name == index.Field.Name {
					return entity.ID, field, true
				}
			}
		}
	}
	return uuid.Nil, schema.FieldSpec{}, false
}

func schemaFieldsForNamespace(properties, payload, meta []schema.FieldSpec, namespace string) []schema.FieldSpec {
	switch namespace {
	case "properties":
		return properties
	case "payload":
		return payload
	case "meta":
		return meta
	default:
		return nil
	}
}

func appendAffectedIndex(index map[string][]catalogmodel.ResourceIdentity, key string, identity catalogmodel.ResourceIdentity) {
	for _, existing := range index[key] {
		if schemaDependencyIdentityKey(existing) == schemaDependencyIdentityKey(identity) {
			return
		}
	}
	index[key] = append(index[key], identity)
}
