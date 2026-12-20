package service

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	derivedmodel "github.com/myceldb/mycel/internal/derived/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	lexicalanalyzer "github.com/myceldb/mycel/internal/search/lexical/analyzer"
	analyzercatalog "github.com/myceldb/mycel/internal/search/lexical/analyzer/catalog"
	lexicaldocument "github.com/myceldb/mycel/internal/search/lexical/document"
)

type EmbeddingTypeReader interface {
	GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error)
}

type CatalogContractResolver struct {
	authority      Authority
	embeddingTypes EmbeddingTypeReader
}

func NewCatalogContractResolver(authority Authority, embeddingTypes EmbeddingTypeReader) (*CatalogContractResolver, error) {
	if authority == nil || embeddingTypes == nil {
		return nil, fmt.Errorf("%w: domain and embedding-type authorities are required", ErrInvalidArgument)
	}
	return &CatalogContractResolver{authority: authority, embeddingTypes: embeddingTypes}, nil
}

func (r *CatalogContractResolver) ResolveVectorContract(ctx context.Context, scope Scope, definitionVersionIDs []string, embeddingTypeID string) (VectorContract, error) {
	scope, domainID, err := validateScope(scope)
	if err != nil {
		return VectorContract{}, err
	}
	embeddingTypeID = strings.TrimSpace(embeddingTypeID)
	if _, err := uuid.Parse(embeddingTypeID); err != nil {
		return VectorContract{}, fmt.Errorf("%w: embedding_type_id must be a UUID", ErrInvalidArgument)
	}
	ids := uniqueSorted(definitionVersionIDs)
	if len(ids) == 0 {
		return VectorContract{}, fmt.Errorf("%w: embedding definition membership is required", ErrInvalidArgument)
	}
	schema, _, _, err := r.authority.ReadDomainSchemaTransaction(ctx, scope.SpaceID, domainID)
	if err != nil {
		return VectorContract{}, err
	}
	schema = schema.Normalize()
	dependencies := make([]catalogmodel.ResolvedDependency, 0, len(ids)+1)
	var definitionFingerprint string
	for _, id := range ids {
		version, ok := schema.Catalog.EmbeddingDefinitionVersions[definitionmodel.VersionID(id)]
		if !ok {
			return VectorContract{}, fmt.Errorf("%w: embedding definition version %s was not found", ErrNotFound, id)
		}
		if version.SpaceID != scope.SpaceID || version.DomainID != scope.DomainID {
			return VectorContract{}, fmt.Errorf("%w: embedding definition version belongs to another scope", ErrInvalidArgument)
		}
		if version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady || version.ClaimBindingState != catalogmodel.LocalClaimBound {
			return VectorContract{}, fmt.Errorf("%w: embedding definition version is not active, ready, and claim-bound", ErrPreconditionChanged)
		}
		if strings.TrimSpace(version.EmbeddingTypeID) != embeddingTypeID {
			return VectorContract{}, fmt.Errorf("%w: index membership mixes embedding types", ErrInvalidArgument)
		}
		if definitionFingerprint == "" {
			definitionFingerprint = strings.TrimSpace(version.EmbeddingTypeFingerprint)
		} else if definitionFingerprint != strings.TrimSpace(version.EmbeddingTypeFingerprint) {
			return VectorContract{}, fmt.Errorf("%w: index membership mixes embedding type fingerprints", ErrInvalidArgument)
		}
		dependencies = append(dependencies, catalogmodel.ResolvedDependency{
			Identity:              catalogmodel.ResourceIdentity{ResourceType: "embedding_definition_version", ResourceID: string(version.DefinitionID), VersionID: string(version.ID), SpaceID: scope.SpaceID, DomainID: scope.DomainID},
			StructuralFingerprint: version.StructuralFingerprint, DependencyKind: "INDEX_MEMBERSHIP",
		})
	}
	typeItem, err := r.embeddingTypes.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(embeddingTypeID))
	if err != nil {
		return VectorContract{}, err
	}
	// Embedding types are global catalog contracts. Their SpaceID identifies the
	// vector space (for example, a provider/model space), not the workspace whose
	// embedding definition versions are being indexed. Definition versions above
	// remain responsible for enforcing the request workspace and domain scope.
	if strings.TrimSpace(typeItem.SpaceID) == "" || (typeItem.Lifecycle != catalogmodel.LifecycleActive && typeItem.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return VectorContract{}, fmt.Errorf("%w: embedding type is unavailable for new index use", ErrPreconditionChanged)
	}
	if typeItem.StructuralFingerprint == "" || typeItem.StructuralFingerprint != definitionFingerprint {
		return VectorContract{}, fmt.Errorf("%w: embedding type fingerprint changed", ErrPreconditionChanged)
	}
	metric, err := indexMetric(typeItem.NumericalContract.Metric)
	if err != nil {
		return VectorContract{}, err
	}
	dependencies = append(dependencies, catalogmodel.ResolvedDependency{
		Identity:              catalogmodel.ResourceIdentity{ResourceType: "embedding_type", ResourceID: string(typeItem.ID), SpaceID: typeItem.SpaceID},
		StructuralFingerprint: typeItem.StructuralFingerprint, DependencyKind: "VECTOR_TYPE",
	})
	sort.Slice(dependencies, func(i, j int) bool {
		left, right := dependencies[i].Identity, dependencies[j].Identity
		if left.ResourceType != right.ResourceType {
			return left.ResourceType < right.ResourceType
		}
		if left.ResourceID != right.ResourceID {
			return left.ResourceID < right.ResourceID
		}
		return left.VersionID < right.VersionID
	})
	return VectorContract{EmbeddingTypeID: embeddingTypeID, EmbeddingTypeFingerprint: typeItem.StructuralFingerprint, Dimensions: typeItem.Dimensions, Metric: metric, Dependencies: dependencies}, nil
}

func (r *CatalogContractResolver) ResolveLexicalContract(ctx context.Context, scope Scope, projections []indexmodel.LexicalDocumentProjection) (LexicalContract, error) {
	scope, domainID, err := validateScope(scope)
	if err != nil {
		return LexicalContract{}, err
	}
	normalized := (indexmodel.Version{Membership: indexmodel.MembershipDefinition{LexicalProjections: projections}}).Normalized().Membership.LexicalProjections
	if len(normalized) == 0 {
		return LexicalContract{}, fmt.Errorf("%w: lexical membership is required", ErrInvalidArgument)
	}
	schema, _, _, err := r.authority.ReadDomainSchemaTransaction(ctx, scope.SpaceID, domainID)
	if err != nil {
		return LexicalContract{}, err
	}
	schema = schema.Normalize()
	dependencies := make([]catalogmodel.ResolvedDependency, 0)
	seenDependencies := make(map[string]struct{})
	for _, projection := range normalized {
		if projection.EntityKind != derivedmodel.EntityKindNode && projection.EntityKind != derivedmodel.EntityKindEdge {
			return LexicalContract{}, fmt.Errorf("%w: lexical projection entity kind is required", ErrInvalidArgument)
		}
		for _, field := range projection.Fields {
			source, err := resolveLexicalSource(schema, projection.EntityKind, field.SourceFieldID)
			if err != nil {
				return LexicalContract{}, err
			}
			fingerprint, err := indexmodel.RequestDigest(struct {
				EntityKind   derivedmodel.EntityKind `json:"entity_kind"`
				EntityTypeID string                  `json:"entity_type_id,omitempty"`
				FieldID      string                  `json:"field_id"`
				Type         schemamodel.FieldType   `json:"type"`
				Repeated     bool                    `json:"repeated"`
				Wildcard     bool                    `json:"wildcard"`
			}{projection.EntityKind, source.entityTypeID, field.SourceFieldID, source.field.Type, source.field.Repeated, source.wildcard})
			if err != nil {
				return LexicalContract{}, err
			}
			dependencies = appendUniqueDependency(dependencies, seenDependencies, catalogmodel.ResolvedDependency{
				Identity:              catalogmodel.ResourceIdentity{ResourceType: source.resourceType, ResourceID: source.resourceID, VersionID: source.versionID, SpaceID: scope.SpaceID, DomainID: scope.DomainID},
				StructuralFingerprint: fingerprint, DependencyKind: "LEXICAL_SOURCE",
			})
			for _, binding := range []struct {
				versionID string
				pipeline  func(analyzercatalog.Version) analyzercatalog.Pipeline
			}{
				{field.IndexAnalyzerVersionID, func(version analyzercatalog.Version) analyzercatalog.Pipeline { return version.IndexPipeline }},
				{field.SearchAnalyzerVersionID, func(version analyzercatalog.Version) analyzercatalog.Pipeline { return version.SearchPipeline }},
			} {
				version, ok := schema.Catalog.AnalyzerVersions[analyzercatalog.VersionID(strings.TrimSpace(binding.versionID))]
				if !ok {
					return LexicalContract{}, fmt.Errorf("%w: analyzer version %s was not found", ErrNotFound, binding.versionID)
				}
				if version.SpaceID != scope.SpaceID || version.DomainID != scope.DomainID || version.Lifecycle != catalogmodel.LifecycleActive || version.Readiness != catalogmodel.ReadinessReady {
					return LexicalContract{}, fmt.Errorf("%w: analyzer version is not active and ready in the index scope", ErrPreconditionChanged)
				}
				if _, err := lexicalanalyzer.CompileVersion(version); err != nil {
					return LexicalContract{}, fmt.Errorf("%w: analyzer version %s is not executable: %v", ErrPreconditionChanged, version.ID, err)
				}
				pipeline := binding.pipeline(version)
				if field.EmitPositions && !pipeline.EmitPositions {
					return LexicalContract{}, fmt.Errorf("%w: analyzer version %s does not emit required positions", ErrInvalidArgument, version.ID)
				}
				if field.EmitOffsets && !pipeline.EmitOffsets {
					return LexicalContract{}, fmt.Errorf("%w: analyzer version %s does not emit required offsets", ErrInvalidArgument, version.ID)
				}
				dependencies = appendUniqueDependency(dependencies, seenDependencies, catalogmodel.ResolvedDependency{
					Identity:              catalogmodel.ResourceIdentity{ResourceType: "analyzer_version", ResourceID: string(version.AnalyzerID), VersionID: string(version.ID), SpaceID: scope.SpaceID, DomainID: scope.DomainID},
					StructuralFingerprint: version.StructuralFingerprint, DependencyKind: "LEXICAL_ANALYZER",
				})
			}
		}
	}
	sort.Slice(dependencies, func(i, j int) bool {
		left, right := dependencies[i].Identity, dependencies[j].Identity
		if left.ResourceType != right.ResourceType {
			return left.ResourceType < right.ResourceType
		}
		if left.ResourceID != right.ResourceID {
			return left.ResourceID < right.ResourceID
		}
		return left.VersionID < right.VersionID
	})
	return LexicalContract{Dependencies: dependencies}, nil
}

type resolvedLexicalSource struct {
	field        schemamodel.FieldSpec
	entityTypeID string
	resourceType string
	resourceID   string
	versionID    string
	wildcard     bool
}

func resolveLexicalSource(schema schemamodel.DomainSchema, kind derivedmodel.EntityKind, fieldID string) (resolvedLexicalSource, error) {
	if lexicaldocument.IsPermissiveWildcardFieldID(schema.DomainID.String(), kind, fieldID) {
		if schema.Mode != schemamodel.SchemaModePermissive {
			return resolvedLexicalSource{}, fmt.Errorf("%w: permissive lexical wildcard requires a permissive schema", ErrInvalidArgument)
		}
		return resolvedLexicalSource{
			field:        schemamodel.FieldSpec{ID: uuid.MustParse(fieldID), Type: schemamodel.FieldTypeString, Repeated: true},
			resourceType: "schema_permissive_wildcard", resourceID: strings.TrimSpace(fieldID), wildcard: true,
		}, nil
	}
	entityTypeID, field, ok := lexicalSourceField(schema, kind, fieldID)
	if !ok {
		return resolvedLexicalSource{}, fmt.Errorf("%w: lexical source field %s was not found", ErrNotFound, fieldID)
	}
	if field.Type != schemamodel.FieldTypeString {
		return resolvedLexicalSource{}, fmt.Errorf("%w: lexical source field %s must be a string", ErrInvalidArgument, fieldID)
	}
	return resolvedLexicalSource{field: field, entityTypeID: entityTypeID, resourceType: "schema_field", resourceID: entityTypeID, versionID: field.ID.String()}, nil
}

func lexicalSourceField(schema schemamodel.DomainSchema, kind derivedmodel.EntityKind, fieldID string) (string, schemamodel.FieldSpec, bool) {
	fieldID = strings.TrimSpace(fieldID)
	if kind == derivedmodel.EntityKindNode {
		for _, entityType := range schema.NodeTypes {
			if field, ok := fieldByID(fieldID, entityType.Properties, entityType.Payload, entityType.Meta); ok {
				return entityType.ID.String(), field, true
			}
		}
	}
	if kind == derivedmodel.EntityKindEdge {
		for _, entityType := range schema.EdgeTypes {
			if field, ok := fieldByID(fieldID, entityType.Properties, entityType.Payload, entityType.Meta); ok {
				return entityType.ID.String(), field, true
			}
		}
	}
	return "", schemamodel.FieldSpec{}, false
}

func fieldByID(fieldID string, groups ...[]schemamodel.FieldSpec) (schemamodel.FieldSpec, bool) {
	for _, fields := range groups {
		for _, field := range fields {
			if field.ID.String() == fieldID {
				return field, true
			}
		}
	}
	return schemamodel.FieldSpec{}, false
}

func appendUniqueDependency(values []catalogmodel.ResolvedDependency, seen map[string]struct{}, dependency catalogmodel.ResolvedDependency) []catalogmodel.ResolvedDependency {
	identity := dependency.Identity
	key := strings.Join([]string{identity.ResourceType, identity.SpaceID, identity.DomainID, identity.ResourceID, identity.VersionID, dependency.DependencyKind}, "\x00")
	if _, ok := seen[key]; ok {
		return values
	}
	seen[key] = struct{}{}
	return append(values, dependency)
}

func indexMetric(metric catalogmodel.Metric) (indexmodel.Metric, error) {
	switch metric {
	case catalogmodel.MetricCosine:
		return indexmodel.MetricCosine, nil
	case catalogmodel.MetricInnerProduct:
		return indexmodel.MetricInnerProduct, nil
	case catalogmodel.MetricSquaredL2:
		return indexmodel.MetricSquaredL2, nil
	default:
		return "", fmt.Errorf("%w: unsupported embedding type metric %q", ErrInvalidArgument, metric)
	}
}

func uniqueSorted(values []string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}
