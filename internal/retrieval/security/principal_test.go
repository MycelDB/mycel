package security

import (
	"context"
	"errors"
	"testing"

	principalservice "github.com/myceldb/mycel/internal/identity/service/principal"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

type principalSecurityPopulation struct {
	class    principalservice.DomainAccessPopulationClass
	revision string
}

func (f principalSecurityPopulation) ClassifyDomainAccessPopulation(context.Context, string, string) (principalservice.DomainAccessPopulation, error) {
	return principalservice.DomainAccessPopulation{Class: f.class, MembershipPolicyFingerprint: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AuthorizationRevision: f.revision}, nil
}

type principalSecurityDomains struct{ denied bool }

func (f principalSecurityDomains) AuthorizeDomainCapability(context.Context, string, string, string, string) error {
	if f.denied {
		return errors.New("denied")
	}
	return nil
}

type principalSecurityRevisions struct{ principal uint64 }

func (f *principalSecurityRevisions) ReadSecurityRevisions(context.Context, string, string, string, string) (uint64, uint64, uint64, uint64, error) {
	return f.principal, 2, 3, 4, nil
}

type principalSecurityGraph struct{ revision uint64 }

func (f *principalSecurityGraph) DomainSecurityRevision(context.Context, string, string) (uint64, error) {
	return f.revision, nil
}

func TestPrincipalControllerRecheckDetectsAuthorizationRevisionChange(t *testing.T) {
	revisions := &principalSecurityRevisions{principal: 1}
	graph := &principalSecurityGraph{revision: 5}
	controller, err := NewPrincipalController(principalSecurityPopulation{class: principalservice.DomainAccessPopulationHomogeneous, revision: "policy-1"}, principalSecurityDomains{}, revisions, graph, nil)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := controller.Capture(context.Background(), CaptureRequest{Scope: Scope{SpaceID: "space-1", DomainID: "domain-1"}, PrincipalID: "principal-1", AuthSessionID: "session-1"})
	if err != nil {
		t.Fatal(err)
	}
	if binding.AuthSessionID != "session-1" || binding.SpaceID != "space-1" || binding.DomainID != "domain-1" || binding.Class != indexmodel.SecurityPopulationHomogeneous {
		t.Fatalf("binding=%+v", binding)
	}
	if err := controller.Recheck(context.Background(), binding); err != nil {
		t.Fatalf("unchanged recheck: %v", err)
	}
	revisions.principal++
	var typed *retrievalmodel.Error
	if err := controller.Recheck(context.Background(), binding); !errors.As(err, &typed) || typed.Reason != retrievalmodel.ReasonAuthorizationChanged {
		t.Fatalf("changed recheck=%v", err)
	}
}

func TestPrincipalControllerFailsClosedWithoutAuthorizedEntityEnumerator(t *testing.T) {
	controller, err := NewPrincipalController(principalSecurityPopulation{class: principalservice.DomainAccessPopulationFineGrained, revision: "policy-1"}, principalSecurityDomains{}, &principalSecurityRevisions{principal: 1}, &principalSecurityGraph{revision: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := controller.Capture(context.Background(), CaptureRequest{Scope: Scope{SpaceID: "space-1", DomainID: "domain-1"}, PrincipalID: "principal-1"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = controller.AuthorizeEntities(context.Background(), binding, EntityAuthorizationRequest{EligibleEntities: []retrievalmodel.EntityRef{{Kind: "node", ID: "node-1"}}, MaximumEntities: 10})
	var typed *retrievalmodel.Error
	if !errors.As(err, &typed) || typed.Reason != retrievalmodel.ReasonSecurityPopulationUnsupported {
		t.Fatalf("AuthorizeEntities() error=%v", err)
	}
}
