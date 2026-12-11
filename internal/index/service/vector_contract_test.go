package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	definitionmodel "github.com/myceldb/mycel/internal/embedding/definition"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
)

type fakeEmbeddingTypes struct {
	value catalogmodel.EmbeddingType
}

func (f fakeEmbeddingTypes) GetEmbeddingType(context.Context, catalogmodel.EmbeddingTypeID) (catalogmodel.EmbeddingType, error) {
	return f.value, nil
}

func TestCatalogVectorContractResolverPinsDefinitionsAndType(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	typeID := uuid.NewString()
	definitionID := definitionmodel.ID(uuid.NewString())
	versionID := definitionmodel.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("type")
	definitionFingerprint, _ := populationDigestForTest("definition")
	authority.current.Catalog.EmbeddingDefinitionVersions[versionID] = definitionmodel.Version{
		ID: versionID, DefinitionID: definitionID, Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, EmbeddingTypeUsageClaimID: uuid.NewString(),
		ClaimBindingState: catalogmodel.LocalClaimBound, GenerationMode: definitionmodel.GenerationExternal,
		StructuralFingerprint: definitionFingerprint, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
		ETag: "opaque", CreateRevision: 1, UpdateRevision: 1, CreateTime: time.Now().UTC(), UpdateTime: time.Now().UTC(),
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogVectorContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{
		ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "space-a", Dimensions: 4,
		NumericalContract:     catalogmodel.NumericalContract{ComponentFormat: catalogmodel.ComponentFloat32, Metric: catalogmodel.MetricInnerProduct, Normalization: catalogmodel.NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true},
		StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleDeprecated,
	}})
	if err != nil {
		t.Fatal(err)
	}
	contract, err := resolver.ResolveVectorContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []string{string(versionID), string(versionID)}, typeID)
	if err != nil {
		t.Fatalf("ResolveVectorContract() error = %v", err)
	}
	if contract.EmbeddingTypeID != typeID || contract.EmbeddingTypeFingerprint != fingerprint || contract.Dimensions != 4 || contract.Metric != "INNER_PRODUCT" || len(contract.Dependencies) != 2 {
		t.Fatalf("ResolveVectorContract() = %#v", contract)
	}
}

func TestCatalogVectorContractResolverRejectsUnboundDefinition(t *testing.T) {
	domainID := uuid.New()
	authority := newFakeAuthority(domainID)
	typeID := uuid.NewString()
	versionID := definitionmodel.VersionID(uuid.NewString())
	fingerprint, _ := populationDigestForTest("type")
	authority.current.Catalog.EmbeddingDefinitionVersions[versionID] = definitionmodel.Version{
		ID: versionID, DefinitionID: definitionmodel.ID(uuid.NewString()), Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		EmbeddingTypeID: typeID, EmbeddingTypeFingerprint: fingerprint, ClaimBindingState: catalogmodel.LocalClaimAbandoned,
		StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive, Readiness: catalogmodel.ReadinessReady,
	}
	authority.history[1] = cloneSchema(authority.current)
	resolver, err := NewCatalogVectorContractResolver(authority, fakeEmbeddingTypes{value: catalogmodel.EmbeddingType{ID: catalogmodel.EmbeddingTypeID(typeID), SpaceID: "space-a", StructuralFingerprint: fingerprint, Lifecycle: catalogmodel.LifecycleActive}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := resolver.ResolveVectorContract(context.Background(), Scope{SpaceID: "space-a", DomainID: domainID.String()}, []string{string(versionID)}, typeID); err == nil {
		t.Fatal("ResolveVectorContract() accepted an unbound definition version")
	}
}

func populationDigestForTest(value string) (string, error) {
	return indexmodel.RequestDigest(value)
}
