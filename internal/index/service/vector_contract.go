package service

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type EmbeddingTypeReader interface {
	GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error)
}

type CatalogVectorContractResolver struct {
	authority      Authority
	embeddingTypes EmbeddingTypeReader
}

func NewCatalogVectorContractResolver(authority Authority, embeddingTypes EmbeddingTypeReader) (*CatalogVectorContractResolver, error) {
	if authority == nil || embeddingTypes == nil {
		return nil, fmt.Errorf("%w: domain and embedding-type authorities are required", ErrInvalidArgument)
	}
	return &CatalogVectorContractResolver{authority: authority, embeddingTypes: embeddingTypes}, nil
}

func (r *CatalogVectorContractResolver) ResolveVectorContract(ctx context.Context, scope Scope, definitionVersionIDs []string, embeddingTypeID string) (VectorContract, error) {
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
	if typeItem.SpaceID != scope.SpaceID || (typeItem.Lifecycle != catalogmodel.LifecycleActive && typeItem.Lifecycle != catalogmodel.LifecycleDeprecated) {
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
