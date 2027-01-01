package model

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

// Validate checks schema self-consistency.
func Validate(s DomainSchema) error {
	s = s.Normalize()
	if s.DomainID == uuid.Nil {
		return fmt.Errorf("domain id is required")
	}
	switch s.Mode {
	case "", SchemaModePermissive, SchemaModeWarn, SchemaModeStrict:
	default:
		return fmt.Errorf("invalid schema mode %q", s.Mode)
	}
	if err := validateSchemaDefaults(s.Defaults); err != nil {
		return err
	}
	if err := validateSchemaBackfillActions(s.Catalog.BackfillActions); err != nil {
		return err
	}
	if err := indexmodel.ValidateCatalog(s.Catalog.Indexes, s.Catalog.IndexVersions, s.Catalog.SecurityPopulations, s.Catalog.SecurityPopulationVersions, s.Catalog.IndexOperations, s.Catalog.IndexIdempotency); err != nil {
		return err
	}
	if err := indexmodel.ValidateMaintenanceOperations(s.Catalog.MaintenanceOperations, s.Catalog.Revision); err != nil {
		return err
	}
	if err := profilemodel.ValidateCatalog(s.Catalog.SearchProfiles, s.Catalog.SearchProfileVersions, s.Catalog.SearchProfileIdempotency); err != nil {
		return err
	}
	nodeTypes := map[string]NodeType{}
	nodeLabels := map[string]string{}
	entityTypeIDs := map[uuid.UUID]string{}
	fieldIDs := map[uuid.UUID]string{}
	for _, nt := range s.NodeTypes {
		if nt.Name == "" {
			return fmt.Errorf("node type name is required")
		}
		if nt.ID != uuid.Nil {
			if owner, ok := entityTypeIDs[nt.ID]; ok {
				return fmt.Errorf("entity types %q and %q share stable id %s", owner, nt.Name, nt.ID)
			}
			entityTypeIDs[nt.ID] = nt.Name
		}
		if _, ok := nodeTypes[nt.Name]; ok {
			return fmt.Errorf("duplicate node type %q", nt.Name)
		}
		nodeTypes[nt.Name] = nt
		for _, label := range nt.Labels {
			if owner, ok := nodeLabels[label]; ok && owner != nt.Name {
				return fmt.Errorf("node label %q is used by both %q and %q", label, owner, nt.Name)
			}
			nodeLabels[label] = nt.Name
		}
		if err := validateFields("node type "+nt.Name+" properties", nt.Properties, fieldIDs, s.Defaults); err != nil {
			return err
		}
		if err := validateFields("node type "+nt.Name+" payload", nt.Payload, fieldIDs, s.Defaults); err != nil {
			return err
		}
		if err := validateFields("node type "+nt.Name+" meta", nt.Meta, fieldIDs, s.Defaults); err != nil {
			return err
		}
		if nt.Indexing.SemanticDirtyCooldown < 0 {
			return fmt.Errorf("node type %s semantic dirty cooldown must be non-negative", nt.Name)
		}
	}
	edgeTypes := map[string]EdgeType{}
	edgeLabels := map[string]string{}
	for _, et := range s.EdgeTypes {
		if et.Name == "" {
			return fmt.Errorf("edge type name is required")
		}
		if et.ID != uuid.Nil {
			if owner, ok := entityTypeIDs[et.ID]; ok {
				return fmt.Errorf("entity types %q and %q share stable id %s", owner, et.Name, et.ID)
			}
			entityTypeIDs[et.ID] = et.Name
		}
		if _, ok := edgeTypes[et.Name]; ok {
			return fmt.Errorf("duplicate edge type %q", et.Name)
		}
		edgeTypes[et.Name] = et
		for _, label := range et.Labels {
			if owner, ok := edgeLabels[label]; ok && owner != et.Name {
				return fmt.Errorf("edge label %q is used by both %q and %q", label, owner, et.Name)
			}
			edgeLabels[label] = et.Name
		}
		if err := validateEndpoint("edge type "+et.Name+" from", et.From, nodeTypes, nodeLabels); err != nil {
			return err
		}
		if err := validateEndpoint("edge type "+et.Name+" to", et.To, nodeTypes, nodeLabels); err != nil {
			return err
		}
		if err := validateFields("edge type "+et.Name+" properties", et.Properties, fieldIDs, s.Defaults); err != nil {
			return err
		}
		if err := validateFields("edge type "+et.Name+" payload", et.Payload, fieldIDs, s.Defaults); err != nil {
			return err
		}
		if err := validateFields("edge type "+et.Name+" meta", et.Meta, fieldIDs, s.Defaults); err != nil {
			return err
		}
		if et.Indexing.SemanticDirtyCooldown < 0 {
			return fmt.Errorf("edge type %s semantic dirty cooldown must be non-negative", et.Name)
		}
	}
	if err := validateIndexes(s.Indexes, nodeTypes, edgeTypes); err != nil {
		return err
	}
	return nil
}

func validateIndexes(indexes []IndexDefinition, nodeTypes map[string]NodeType, edgeTypes map[string]EdgeType) error {
	seen := map[string]struct{}{}
	for _, idx := range indexes {
		if idx.Name == "" {
			return fmt.Errorf("index name is required")
		}
		if _, ok := seen[idx.Name]; ok {
			return fmt.Errorf("duplicate index %q", idx.Name)
		}
		seen[idx.Name] = struct{}{}
		var fields []FieldSpec
		switch idx.TargetKind {
		case IndexTargetNode:
			nt, ok := nodeTypes[idx.TargetType]
			if !ok {
				return fmt.Errorf("index %q references unknown node type %q", idx.Name, idx.TargetType)
			}
			fields = fieldsForNamespace(nt.Properties, nt.Payload, nt.Meta, idx.Field.Namespace)
		case IndexTargetEdge:
			et, ok := edgeTypes[idx.TargetType]
			if !ok {
				return fmt.Errorf("index %q references unknown edge type %q", idx.Name, idx.TargetType)
			}
			fields = fieldsForNamespace(et.Properties, et.Payload, et.Meta, idx.Field.Namespace)
		default:
			return fmt.Errorf("index %q has invalid target kind %q", idx.Name, idx.TargetKind)
		}
		if idx.Field.Namespace == "" || idx.Field.Name == "" {
			return fmt.Errorf("index %q field path is required", idx.Name)
		}
		if idx.Field.Namespace != "properties" {
			return fmt.Errorf("index %q field namespace %q is not supported", idx.Name, idx.Field.Namespace)
		}
		field, ok := findField(fields, idx.Field.Name)
		if !ok {
			return fmt.Errorf("index %q references unknown field %q.%s", idx.Name, idx.Field.Namespace, idx.Field.Name)
		}
		if field.Repeated {
			return fmt.Errorf("index %q field %q cannot be repeated", idx.Name, idx.Field.Name)
		}
		switch idx.Kind {
		case IndexKindEquality:
			if idx.Direction != "" {
				return fmt.Errorf("index %q direction requires ordered kind", idx.Name)
			}
		case IndexKindOrdered:
			if !isOrderableField(field.Type) {
				return fmt.Errorf("index %q field %q type %q is not orderable", idx.Name, idx.Field.Name, field.Type)
			}
			switch idx.Direction {
			case IndexSortDirectionAsc, IndexSortDirectionDesc:
			default:
				return fmt.Errorf("index %q has invalid direction %q", idx.Name, idx.Direction)
			}
		default:
			return fmt.Errorf("index %q has invalid kind %q", idx.Name, idx.Kind)
		}
	}
	return nil
}

func fieldsForNamespace(properties, payload, meta []FieldSpec, namespace string) []FieldSpec {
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

func findField(fields []FieldSpec, name string) (FieldSpec, bool) {
	for _, field := range fields {
		if field.Name == name {
			return field, true
		}
	}
	return FieldSpec{}, false
}

func isOrderableField(fieldType FieldType) bool {
	switch fieldType {
	case FieldTypeString, FieldTypeInt, FieldTypeFloat, FieldTypeBool, FieldTypeDateTime, FieldTypeDate, FieldTypeEnum:
		return true
	default:
		return false
	}
}

func validateEndpoint(scope string, spec EndpointSpec, nodeTypes map[string]NodeType, nodeLabels map[string]string) error {
	for _, name := range spec.NodeTypes {
		if _, ok := nodeTypes[name]; !ok {
			return fmt.Errorf("%s references unknown node type %q", scope, name)
		}
	}
	for _, label := range spec.Labels {
		if _, ok := nodeLabels[label]; !ok {
			return fmt.Errorf("%s references unknown node label %q", scope, label)
		}
	}
	return nil
}

func validateFields(scope string, fields []FieldSpec, stableIDs map[uuid.UUID]string, defaults SchemaDefaults) error {
	seen := map[string]struct{}{}
	for _, field := range fields {
		name := strings.TrimSpace(field.Name)
		if name == "" {
			return fmt.Errorf("%s contains field with empty name", scope)
		}
		if field.ID != uuid.Nil {
			if owner, ok := stableIDs[field.ID]; ok {
				return fmt.Errorf("%s field %q shares stable id with %s", scope, name, owner)
			}
			stableIDs[field.ID] = scope + "." + name
		}
		if _, ok := seen[name]; ok {
			return fmt.Errorf("%s contains duplicate field %q", scope, name)
		}
		seen[name] = struct{}{}
		switch field.Type {
		case FieldTypeString, FieldTypeInt, FieldTypeFloat, FieldTypeBool, FieldTypeDateTime, FieldTypeDate, FieldTypeObject, FieldTypeMap, FieldTypeJSON, FieldTypeEnum:
		default:
			return fmt.Errorf("%s field %q has invalid type %q", scope, name, field.Type)
		}
		if field.Type == FieldTypeEnum && len(field.EnumValues) == 0 {
			return fmt.Errorf("%s enum field %q requires enum values", scope, name)
		}
		if err := validateOptionalUUID(scope+" field "+name+" analyzer version", field.AnalyzerVersionID); err != nil {
			return err
		}
		if strings.TrimSpace(field.AnalyzerVersionID) != "" && field.Type != FieldTypeString {
			return fmt.Errorf("%s field %q analyzer requires a string field", scope, name)
		}
		if field.PromotionBackfill && strings.TrimSpace(field.PromotedDynamicPath) == "" {
			return fmt.Errorf("%s field %q promotion backfill requires a promoted dynamic path", scope, name)
		}
		if path := strings.TrimSpace(field.PromotedDynamicPath); path != "" && (strings.ContainsAny(path, " \t\n") || !strings.Contains(path, ".")) {
			return fmt.Errorf("%s field %q promoted dynamic path must be a namespace-qualified path", scope, name)
		}
		if field.Embedding != nil && !field.Embedding.Enabled {
			return fmt.Errorf("%s field %q embedding configuration must be enabled", scope, name)
		}
		if field.Embedding != nil && field.Embedding.Enabled {
			if strings.TrimSpace(field.Embedding.Key) == "" {
				return fmt.Errorf("%s field %q embedding key is required", scope, name)
			}
			typeID := field.Embedding.EmbeddingTypeID
			if strings.TrimSpace(typeID) == "" {
				typeID = defaults.EmbeddingTypeID
			}
			if strings.TrimSpace(typeID) == "" {
				return fmt.Errorf("%s field %q embedding type or schema default is required", scope, name)
			}
			if err := validateOptionalUUID(scope+" field "+name+" embedding type", typeID); err != nil {
				return err
			}
			switch field.Embedding.GenerationMode {
			case definition.GenerationMycelManaged, definition.GenerationExternal, definition.GenerationEither:
			default:
				return fmt.Errorf("%s field %q has invalid embedding generation mode %q", scope, name, field.Embedding.GenerationMode)
			}
			managedProfile := field.Embedding.ManagedGenerationProfileVersionID
			if strings.TrimSpace(managedProfile) == "" {
				managedProfile = defaults.ManagedGenerationProfileVersionID
			}
			if field.Embedding.GenerationMode == definition.GenerationMycelManaged && strings.TrimSpace(managedProfile) == "" {
				return fmt.Errorf("%s field %q managed embedding requires a managed generation profile version", scope, name)
			}
			for label, value := range map[string]string{
				"managed generation profile version": managedProfile,
				"query inference profile version":    firstNonEmpty(field.Embedding.QueryInferenceProfileVersionID, defaults.QueryInferenceProfileVersionID),
				"budget policy version":              firstNonEmpty(field.Embedding.BudgetPolicyVersionID, defaults.BudgetPolicyVersionID),
			} {
				if err := validateOptionalUUID(scope+" field "+name+" "+label, value); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func validateSchemaBackfillActions(actions map[string]SchemaBackfillAction) error {
	for key, action := range actions {
		if strings.TrimSpace(key) == "" || action.ID != key || strings.TrimSpace(action.PlanID) == "" {
			return fmt.Errorf("schema backfill action identity is invalid")
		}
		switch action.Kind {
		case SchemaBackfillDynamicField, SchemaBackfillEmbedding:
		default:
			return fmt.Errorf("schema backfill action %q has invalid kind %q", key, action.Kind)
		}
		switch action.State {
		case SchemaBackfillPending, SchemaBackfillRunning, SchemaBackfillComplete, SchemaBackfillFailed, SchemaBackfillCancelled:
		default:
			return fmt.Errorf("schema backfill action %q has invalid state %q", key, action.State)
		}
		if strings.TrimSpace(action.Target.ResourceType) == "" || strings.TrimSpace(action.Target.ResourceID) == "" {
			return fmt.Errorf("schema backfill action %q target is incomplete", key)
		}
		if action.Kind == SchemaBackfillDynamicField && strings.TrimSpace(action.DynamicPath) == "" {
			return fmt.Errorf("schema backfill action %q dynamic path is required", key)
		}
		if action.Kind == SchemaBackfillEmbedding && strings.TrimSpace(action.DefinitionVersionID) == "" {
			return fmt.Errorf("schema backfill action %q definition version is required", key)
		}
		if action.State == SchemaBackfillRunning {
			if strings.TrimSpace(action.LeaseOwner) == "" || action.LeaseGeneration == 0 || action.LeaseExpireTime.IsZero() {
				return fmt.Errorf("schema backfill action %q running lease is incomplete", key)
			}
		} else if action.LeaseOwner != "" || !action.LeaseExpireTime.IsZero() {
			return fmt.Errorf("schema backfill action %q non-running lease must be clear", key)
		}
		if action.State != SchemaBackfillFailed && !action.NextAttemptTime.IsZero() {
			return fmt.Errorf("schema backfill action %q retry time is only valid for failed work", key)
		}
		if action.UpdateRevision < action.CreateRevision || len(action.Checkpoint) > 4096 || len(action.Diagnostic) > 4096 {
			return fmt.Errorf("schema backfill action %q progress metadata is invalid", key)
		}
	}
	return nil
}

func validateSchemaDefaults(defaults SchemaDefaults) error {
	for label, value := range map[string]string{
		"embedding type":                     defaults.EmbeddingTypeID,
		"embedding definition version":       defaults.EmbeddingDefinitionVersionID,
		"analyzer version":                   defaults.AnalyzerVersionID,
		"managed generation profile version": defaults.ManagedGenerationProfileVersionID,
		"query inference profile version":    defaults.QueryInferenceProfileVersionID,
		"budget policy version":              defaults.BudgetPolicyVersionID,
	} {
		if err := validateOptionalUUID("schema default "+label, value); err != nil {
			return err
		}
	}
	return nil
}

func validateOptionalUUID(scope, value string) error {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	if _, err := uuid.Parse(value); err != nil {
		return fmt.Errorf("%s must be a UUID", scope)
	}
	return nil
}

func firstNonEmpty(value, fallback string) string {
	if strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}
