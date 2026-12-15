package service

import (
	"context"
	"errors"
	"sort"
	"strings"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definition "github.com/myceldb/mycel/internal/embedding/definition"
	inference "github.com/myceldb/mycel/internal/inference/model"
	schema "github.com/myceldb/mycel/internal/schema/model"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// EmbeddingTypeAuthority supplies exact global type contracts without provider
// or partition calls.
type EmbeddingTypeAuthority interface {
	GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error)
}

// InferenceDefaultAuthority resolves exact immutable profile and budget
// versions. Resolution is control-plane only and never invokes a provider.
type InferenceDefaultAuthority interface {
	GetInferenceProfileVersion(context.Context, inference.ResourceScope, string) (inference.InferenceProfileVersion, error)
	GetInferenceBudgetPolicyVersion(context.Context, inference.ResourceScope, string) (inference.InferenceBudgetPolicyVersion, error)
}

func (m *SchemaManager) SetEmbeddingTypeAuthority(authority EmbeddingTypeAuthority) {
	m.embeddingTypes = authority
}

func (m *SchemaManager) SetInferenceDefaultAuthority(authority InferenceDefaultAuthority) {
	m.inferenceDefaults = authority
}

func applyInheritedSchemaDefaults(value *schema.DomainSchema) {
	if value == nil {
		return
	}
	apply := func(fields []schema.FieldSpec) {
		for index := range fields {
			field := &fields[index]
			if field.Type == schema.FieldTypeString && field.AnalyzerVersionID == "" {
				field.AnalyzerVersionID = value.Defaults.AnalyzerVersionID
			}
			if field.Embedding == nil || !field.Embedding.Enabled {
				continue
			}
			if field.Embedding.EmbeddingTypeID == "" {
				field.Embedding.EmbeddingTypeID = value.Defaults.EmbeddingTypeID
			}
			if field.Embedding.ManagedGenerationProfileVersionID == "" {
				field.Embedding.ManagedGenerationProfileVersionID = value.Defaults.ManagedGenerationProfileVersionID
			}
			if field.Embedding.QueryInferenceProfileVersionID == "" {
				field.Embedding.QueryInferenceProfileVersionID = value.Defaults.QueryInferenceProfileVersionID
			}
			if field.Embedding.BudgetPolicyVersionID == "" {
				field.Embedding.BudgetPolicyVersionID = value.Defaults.BudgetPolicyVersionID
			}
		}
	}
	for index := range value.NodeTypes {
		apply(value.NodeTypes[index].Properties)
		apply(value.NodeTypes[index].Payload)
		apply(value.NodeTypes[index].Meta)
	}
	for index := range value.EdgeTypes {
		apply(value.EdgeTypes[index].Properties)
		apply(value.EdgeTypes[index].Payload)
		apply(value.EdgeTypes[index].Meta)
	}
}

func schemaRequiresDefaultResolution(value schema.DomainSchema) bool {
	if value.Defaults != (schema.SchemaDefaults{}) {
		return true
	}
	for _, field := range schemaPlanFields(value) {
		if field.field.AnalyzerVersionID != "" || (field.field.Embedding != nil && field.field.Embedding.Enabled) {
			return true
		}
	}
	return false
}

func schemaRequiresManagedPlanning(value schema.DomainSchema) bool {
	if schemaRequiresDefaultResolution(value) {
		return true
	}
	for _, field := range schemaPlanFields(value) {
		if field.field.PromotedDynamicPath != "" {
			return true
		}
	}
	return false
}

func (m *SchemaManager) resolveSchemaPlanDefaults(ctx context.Context, spaceID string, value schema.DomainSchema) ([]SchemaResolvedDefault, []catalogmodel.ResolvedDependency, []catalogmodel.ValidationDiagnostic) {
	resolved := make([]SchemaResolvedDefault, 0)
	dependencies := make([]catalogmodel.ResolvedDependency, 0)
	diagnostics := make([]catalogmodel.ValidationDiagnostic, 0)
	seen := map[string]struct{}{}
	add := func(path, kind string, identity catalogmodel.ResourceIdentity, fingerprint string) {
		resolved = append(resolved, SchemaResolvedDefault{Path: path, Resource: identity, StructuralFingerprint: fingerprint})
		key := schemaDependencyIdentityKey(identity)
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{Identity: identity, StructuralFingerprint: fingerprint, DependencyKind: kind})
	}
	addDiagnostic := func(path, code, message string) {
		diagnostics = append(diagnostics, catalogmodel.ValidationDiagnostic{Code: code, Severity: catalogmodel.DiagnosticError, Path: path, Message: message})
	}

	if id := strings.TrimSpace(value.Defaults.EmbeddingDefinitionVersionID); id != "" {
		version, ok := value.Catalog.EmbeddingDefinitionVersions[definition.VersionID(id)]
		path := "schema.defaults.embedding_definition_version"
		if !ok {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_FOUND", "embedding definition version is not present in the domain catalog")
		} else if strings.TrimSpace(version.StructuralFingerprint) == "" {
			addDiagnostic(path, "SCHEMA_DEFAULT_INCOMPATIBLE", "embedding definition version structural fingerprint is unavailable")
		} else if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady || version.ClaimBindingState != catalogmodel.LocalClaimBound {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_READY", "embedding definition version is not active, ready, and claim-bound")
		} else if value.Defaults.EmbeddingTypeID != "" && version.EmbeddingTypeID != value.Defaults.EmbeddingTypeID {
			addDiagnostic(path, "SCHEMA_DEFAULT_TYPE_MISMATCH", "embedding definition version type does not match the schema default")
		} else if value.Defaults.ManagedGenerationProfileVersionID != "" && version.ManagedGenerationProfileVersionID != value.Defaults.ManagedGenerationProfileVersionID {
			addDiagnostic(path, "SCHEMA_DEFAULT_PROFILE_MISMATCH", "embedding definition version managed profile does not match the schema default")
		} else if value.Defaults.QueryInferenceProfileVersionID != "" && version.QueryInferenceProfileVersionID != value.Defaults.QueryInferenceProfileVersionID {
			addDiagnostic(path, "SCHEMA_DEFAULT_PROFILE_MISMATCH", "embedding definition version query profile does not match the schema default")
		} else if value.Defaults.BudgetPolicyVersionID != "" && version.BudgetPolicyVersionID != value.Defaults.BudgetPolicyVersionID {
			addDiagnostic(path, "SCHEMA_DEFAULT_BUDGET_MISMATCH", "embedding definition version budget does not match the schema default")
		} else {
			identity := catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(version.DefinitionID), VersionID: string(version.ID), SpaceID: spaceID, DomainID: value.DomainID.String()}
			add(path, "schema_default", identity, version.StructuralFingerprint)
		}
	}

	if id := strings.TrimSpace(value.Defaults.AnalyzerVersionID); id != "" {
		version, ok := value.Catalog.AnalyzerVersions[analyzercatalog.VersionID(id)]
		path := "schema.defaults.analyzer_version"
		if !ok {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_FOUND", "analyzer version is not present in the domain catalog")
		} else if strings.TrimSpace(version.StructuralFingerprint) == "" {
			addDiagnostic(path, "SCHEMA_DEFAULT_INCOMPATIBLE", "analyzer version structural fingerprint is unavailable")
		} else if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_READY", "analyzer version is not active and ready")
		} else {
			identity := catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", ResourceID: string(version.AnalyzerID), VersionID: string(version.ID), SpaceID: spaceID, DomainID: value.DomainID.String()}
			add(path, "schema_default", identity, version.StructuralFingerprint)
		}
	}

	if id := strings.TrimSpace(value.Defaults.EmbeddingTypeID); id != "" {
		path := "schema.defaults.embedding_type"
		if m.embeddingTypes == nil {
			addDiagnostic(path, "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", "embedding type authority is not configured")
		} else if item, err := m.embeddingTypes.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(id)); err != nil {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_FOUND", sanitizedDefaultResolutionError(err, "embedding type is unavailable"))
		} else if strings.TrimSpace(item.StructuralFingerprint) == "" {
			addDiagnostic(path, "SCHEMA_DEFAULT_INCOMPATIBLE", "embedding type structural fingerprint is unavailable")
		} else if item.Lifecycle != catalogmodel.LifecycleActive {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_READY", "embedding type is not active")
		} else {
			identity := catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: string(item.ID)}
			add(path, "schema_default", identity, item.StructuralFingerprint)
		}
	}

	resolveProfile := func(path, id, expectedTypeID, expectedBudgetID string, requiredMode inference.WorkloadMode) {
		id = strings.TrimSpace(id)
		if id == "" {
			return
		}
		if m.inferenceDefaults == nil {
			addDiagnostic(path, "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", "inference profile authority is not configured")
			return
		}
		item, err := m.getInferenceProfileVersion(ctx, spaceID, value.DomainID.String(), id)
		if err != nil {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_FOUND", sanitizedDefaultResolutionError(err, "inference profile version is unavailable"))
			return
		}
		if strings.TrimSpace(item.StructuralFingerprint) == "" {
			addDiagnostic(path, "SCHEMA_DEFAULT_INCOMPATIBLE", "inference profile structural fingerprint is unavailable")
			return
		}
		if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady || !workloadModeContains(item.UsageModes, requiredMode) {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_READY", "inference profile version is not active, ready, and compatible with the required usage mode")
			return
		}
		if expectedTypeID != "" {
			if item.EmbeddingTypeID != expectedTypeID || item.EmbeddingTypeFingerprint == "" {
				addDiagnostic(path, "SCHEMA_DEFAULT_TYPE_MISMATCH", "inference profile embedding type does not match the schema default")
				return
			}
			if m.embeddingTypes == nil {
				addDiagnostic(path, "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", "embedding type authority is not configured")
				return
			}
			typeItem, err := m.embeddingTypes.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(expectedTypeID))
			if err != nil || typeItem.StructuralFingerprint != item.EmbeddingTypeFingerprint {
				addDiagnostic(path, "SCHEMA_DEFAULT_TYPE_MISMATCH", "inference profile embedding type fingerprint does not match the authoritative type")
				return
			}
		}
		if expectedBudgetID != "" && item.BudgetPolicyVersionID != "" && item.BudgetPolicyVersionID != expectedBudgetID {
			addDiagnostic(path, "SCHEMA_DEFAULT_BUDGET_MISMATCH", "inference profile budget policy does not match the resolved schema budget")
			return
		}
		identity := catalogmodel.ResourceIdentity{ResourceType: "inference_profile_version", ResourceID: item.ProfileID, VersionID: item.ID, SpaceID: item.Scope.SpaceID, DomainID: item.Scope.DomainID}
		add(path, "schema_default", identity, item.StructuralFingerprint)
	}
	resolveProfile("schema.defaults.managed_generation_profile_version", value.Defaults.ManagedGenerationProfileVersionID, value.Defaults.EmbeddingTypeID, value.Defaults.BudgetPolicyVersionID, inference.WorkloadManagedGeneration)
	resolveProfile("schema.defaults.query_inference_profile_version", value.Defaults.QueryInferenceProfileVersionID, value.Defaults.EmbeddingTypeID, value.Defaults.BudgetPolicyVersionID, inference.WorkloadRetrieval)

	if id := strings.TrimSpace(value.Defaults.BudgetPolicyVersionID); id != "" {
		path := "schema.defaults.budget_policy_version"
		if m.inferenceDefaults == nil {
			addDiagnostic(path, "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", "inference budget authority is not configured")
		} else if item, err := m.getInferenceBudgetVersion(ctx, spaceID, value.DomainID.String(), id); err != nil {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_FOUND", sanitizedDefaultResolutionError(err, "inference budget policy version is unavailable"))
		} else if strings.TrimSpace(item.StructuralFingerprint) == "" {
			addDiagnostic(path, "SCHEMA_DEFAULT_INCOMPATIBLE", "inference budget policy structural fingerprint is unavailable")
		} else if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady {
			addDiagnostic(path, "SCHEMA_DEFAULT_NOT_READY", "inference budget policy version is not active and ready")
		} else {
			identity := catalogmodel.ResourceIdentity{ResourceType: "inference_budget_policy_version", ResourceID: item.PolicyID, VersionID: item.ID, SpaceID: item.Scope.SpaceID, DomainID: item.Scope.DomainID}
			add(path, "schema_default", identity, item.StructuralFingerprint)
		}
	}

	for _, field := range schemaPlanFields(value) {
		path := field.path
		if id := strings.TrimSpace(field.field.AnalyzerVersionID); id != "" && id != strings.TrimSpace(value.Defaults.AnalyzerVersionID) {
			version, ok := value.Catalog.AnalyzerVersions[analyzercatalog.VersionID(id)]
			if !ok {
				addDiagnostic(path+".analyzer_version", "SCHEMA_DEFAULT_NOT_FOUND", "field analyzer version is not present in the domain catalog")
			} else if strings.TrimSpace(version.StructuralFingerprint) == "" {
				addDiagnostic(path+".analyzer_version", "SCHEMA_DEFAULT_INCOMPATIBLE", "field analyzer version structural fingerprint is unavailable")
			} else if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
				addDiagnostic(path+".analyzer_version", "SCHEMA_DEFAULT_NOT_READY", "field analyzer version is not active and ready")
			} else {
				identity := catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", ResourceID: string(version.AnalyzerID), VersionID: string(version.ID), SpaceID: spaceID, DomainID: value.DomainID.String()}
				add(path+".analyzer_version", "field_default", identity, version.StructuralFingerprint)
			}
		}
		embedding := field.field.Embedding
		if embedding == nil || !embedding.Enabled {
			continue
		}
		typeID := strings.TrimSpace(embedding.EmbeddingTypeID)
		if typeID != "" && typeID != strings.TrimSpace(value.Defaults.EmbeddingTypeID) {
			typePath := path + ".embedding_type"
			if m.embeddingTypes == nil {
				addDiagnostic(typePath, "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", "embedding type authority is not configured")
			} else if item, err := m.embeddingTypes.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(typeID)); err != nil {
				addDiagnostic(typePath, "SCHEMA_DEFAULT_NOT_FOUND", sanitizedDefaultResolutionError(err, "embedding type is unavailable"))
			} else if strings.TrimSpace(item.StructuralFingerprint) == "" {
				addDiagnostic(typePath, "SCHEMA_DEFAULT_INCOMPATIBLE", "embedding type structural fingerprint is unavailable")
			} else if item.Lifecycle != catalogmodel.LifecycleActive {
				addDiagnostic(typePath, "SCHEMA_DEFAULT_NOT_READY", "embedding type is not active")
			} else {
				add(typePath, "field_default", catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: string(item.ID)}, item.StructuralFingerprint)
			}
		}
		if id := strings.TrimSpace(embedding.ManagedGenerationProfileVersionID); id != "" && (id != strings.TrimSpace(value.Defaults.ManagedGenerationProfileVersionID) || typeID != strings.TrimSpace(value.Defaults.EmbeddingTypeID)) {
			resolveProfile(path+".managed_generation_profile_version", id, typeID, embedding.BudgetPolicyVersionID, inference.WorkloadManagedGeneration)
		}
		if id := strings.TrimSpace(embedding.QueryInferenceProfileVersionID); id != "" && (id != strings.TrimSpace(value.Defaults.QueryInferenceProfileVersionID) || typeID != strings.TrimSpace(value.Defaults.EmbeddingTypeID)) {
			resolveProfile(path+".query_inference_profile_version", id, typeID, embedding.BudgetPolicyVersionID, inference.WorkloadRetrieval)
		}
		if id := strings.TrimSpace(embedding.BudgetPolicyVersionID); id != "" && id != strings.TrimSpace(value.Defaults.BudgetPolicyVersionID) {
			budgetPath := path + ".budget_policy_version"
			if m.inferenceDefaults == nil {
				addDiagnostic(budgetPath, "SCHEMA_DEFAULT_AUTHORITY_UNAVAILABLE", "inference budget authority is not configured")
			} else if item, err := m.getInferenceBudgetVersion(ctx, spaceID, value.DomainID.String(), id); err != nil {
				addDiagnostic(budgetPath, "SCHEMA_DEFAULT_NOT_FOUND", sanitizedDefaultResolutionError(err, "inference budget policy version is unavailable"))
			} else if strings.TrimSpace(item.StructuralFingerprint) == "" {
				addDiagnostic(budgetPath, "SCHEMA_DEFAULT_INCOMPATIBLE", "inference budget policy structural fingerprint is unavailable")
			} else if item.Lifecycle != catalogmodel.LifecycleActive || item.Readiness != catalogmodel.ReadinessReady {
				addDiagnostic(budgetPath, "SCHEMA_DEFAULT_NOT_READY", "inference budget policy version is not active and ready")
			} else {
				identity := catalogmodel.ResourceIdentity{ResourceType: "inference_budget_policy_version", ResourceID: item.PolicyID, VersionID: item.ID, SpaceID: item.Scope.SpaceID, DomainID: item.Scope.DomainID}
				add(budgetPath, "field_default", identity, item.StructuralFingerprint)
			}
		}
	}

	sort.Slice(resolved, func(i, j int) bool { return resolved[i].Path < resolved[j].Path })
	sort.Slice(dependencies, func(i, j int) bool {
		return schemaDependencyIdentityKey(dependencies[i].Identity) < schemaDependencyIdentityKey(dependencies[j].Identity)
	})
	sort.Slice(diagnostics, func(i, j int) bool {
		if diagnostics[i].Path != diagnostics[j].Path {
			return diagnostics[i].Path < diagnostics[j].Path
		}
		return diagnostics[i].Code < diagnostics[j].Code
	})
	return resolved, dependencies, diagnostics
}

type schemaPlanFieldRef struct {
	path  string
	field schema.FieldSpec
}

func schemaPlanFields(value schema.DomainSchema) []schemaPlanFieldRef {
	out := make([]schemaPlanFieldRef, 0)
	appendFields := func(kind, name, namespace string, fields []schema.FieldSpec) {
		for _, field := range fields {
			out = append(out, schemaPlanFieldRef{path: strings.Join([]string{kind, name, namespace, field.Name}, "."), field: field})
		}
	}
	for _, entity := range value.NodeTypes {
		appendFields("node", entity.Name, "properties", entity.Properties)
		appendFields("node", entity.Name, "payload", entity.Payload)
		appendFields("node", entity.Name, "meta", entity.Meta)
	}
	for _, entity := range value.EdgeTypes {
		appendFields("edge", entity.Name, "properties", entity.Properties)
		appendFields("edge", entity.Name, "payload", entity.Payload)
		appendFields("edge", entity.Name, "meta", entity.Meta)
	}
	return out
}

func (m *SchemaManager) getInferenceProfileVersion(ctx context.Context, spaceID, domainID, id string) (inference.InferenceProfileVersion, error) {
	var last error
	for _, scope := range []inference.ResourceScope{{SpaceID: spaceID, DomainID: domainID}, {SpaceID: spaceID}, {}} {
		item, err := m.inferenceDefaults.GetInferenceProfileVersion(ctx, scope, id)
		if err == nil {
			return item, nil
		}
		last = err
		if status.Code(err) != codes.NotFound {
			return inference.InferenceProfileVersion{}, err
		}
	}
	return inference.InferenceProfileVersion{}, last
}

func (m *SchemaManager) getInferenceBudgetVersion(ctx context.Context, spaceID, domainID, id string) (inference.InferenceBudgetPolicyVersion, error) {
	var last error
	for _, scope := range []inference.ResourceScope{{SpaceID: spaceID, DomainID: domainID}, {SpaceID: spaceID}, {}} {
		item, err := m.inferenceDefaults.GetInferenceBudgetPolicyVersion(ctx, scope, id)
		if err == nil {
			return item, nil
		}
		last = err
		if status.Code(err) != codes.NotFound {
			return inference.InferenceBudgetPolicyVersion{}, err
		}
	}
	return inference.InferenceBudgetPolicyVersion{}, last
}

func workloadModeContains(values []inference.WorkloadMode, target inference.WorkloadMode) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func sanitizedDefaultResolutionError(err error, fallback string) string {
	if err == nil {
		return fallback
	}
	if status.Code(err) == codes.NotFound || errors.Is(err, schema.ErrNotFound) {
		return fallback
	}
	return fallback + ": " + err.Error()
}
