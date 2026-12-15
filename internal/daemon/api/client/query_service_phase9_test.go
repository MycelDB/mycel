package client

import (
	"context"
	"testing"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexservice "github.com/myceldb/mycel/internal/index/service"
	querylogical "github.com/myceldb/mycel/internal/query/logical"
	sessionmodel "github.com/myceldb/mycel/internal/session/model"
)

type phase9IndexCatalog struct {
	index   indexmodel.Index
	version indexmodel.Version
}

func (f phase9IndexCatalog) GetIndex(context.Context, indexservice.Scope, indexmodel.IndexID, uint64) (indexmodel.Index, uint64, error) {
	return f.index, f.index.Revision, nil
}
func (f phase9IndexCatalog) GetVersion(context.Context, indexservice.Scope, indexmodel.IndexVersionID, uint64) (indexmodel.Version, uint64, error) {
	return f.version, f.version.Revision, nil
}
func TestResolveDirectSearchVersionPinsImmutableStructuralAndSecurityIdentity(t *testing.T) {
	catalog := phase9IndexCatalog{
		index:   indexmodel.Index{ID: "index-1", SpaceID: "space-1", DomainID: "domain-1", Kind: indexmodel.KindLexical, ActiveVersionID: "version-1", Revision: 12},
		version: indexmodel.Version{ID: "version-1", IndexID: "index-1", SpaceID: "space-1", DomainID: "domain-1", Kind: indexmodel.KindLexical, Lifecycle: indexmodel.VersionLifecycleActive, Readiness: catalogmodel.ReadinessReady, StructuralFingerprint: "index-fingerprint", SecurityPopulation: indexmodel.SecurityPopulationBinding{SecurityPopulationVersionID: "population-version-1", MembershipPolicyFingerprint: "policy-fingerprint"}, Revision: 12},
	}
	service := (&QueryService{}).WithIndexManager(catalog)
	statement := querylogical.ReadStatement(querylogical.Query{Search: &querylogical.DirectSearch{Kind: querylogical.SearchKindLexical, IndexID: "index-1"}})
	tx := sessionmodel.GraphTransaction{SpaceID: "space-1", DomainID: "domain-1", BaseRevision: 12}
	if err := service.resolveDirectSearchVersion(context.Background(), tx, &statement, nil); err != nil {
		t.Fatal(err)
	}
	search := statement.Read.Search
	if search.IndexVersionID != "version-1" || search.IndexStructuralFingerprint != "index-fingerprint" || search.SecurityPopulationVersionID != "population-version-1" || search.MembershipPolicyFingerprint != "policy-fingerprint" {
		t.Fatalf("resolved search = %+v", search)
	}
}

func TestResolveDirectSearchVersionRejectsNonActiveOrNonReadyVersion(t *testing.T) {
	catalog := phase9IndexCatalog{
		index:   indexmodel.Index{ID: "index-1", ActiveVersionID: "version-1", Kind: indexmodel.KindVector},
		version: indexmodel.Version{ID: "version-1", IndexID: "index-1", Kind: indexmodel.KindVector, Lifecycle: indexmodel.VersionLifecyclePreparing, Readiness: catalogmodel.ReadinessReady},
	}
	service := (&QueryService{}).WithIndexManager(catalog)
	statement := querylogical.ReadStatement(querylogical.Query{Search: &querylogical.DirectSearch{Kind: querylogical.SearchKindVector, IndexID: "index-1"}})
	if err := service.resolveDirectSearchVersion(context.Background(), sessionmodel.GraphTransaction{}, &statement, nil); err == nil {
		t.Fatal("non-active version was accepted")
	}
}
