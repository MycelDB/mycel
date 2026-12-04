package principal

import (
	"testing"
)

func TestClassifyDomainAccessPopulationTracksCoarsePolicyWithoutChangingMembership(t *testing.T) {
	module, ctx := newTestModule(t)
	spaceID := "00000000-0000-0000-0000-000000000101"
	domainID := "00000000-0000-0000-0000-000000000102"
	before, err := module.ClassifyDomainAccessPopulation(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if before.Class != DomainAccessPopulationHomogeneous || len(before.MembershipPolicyFingerprint) != 64 || len(before.AuthorizationRevision) != 64 {
		t.Fatalf("initial classification = %#v", before)
	}
	viewer, err := module.CreatePrincipal(ctx, CreatePrincipalInput{Username: "population-viewer", Password: "viewer-pass", LoginEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	binding, _, err := module.GrantRole(ctx, viewer.ID, RoleSpaceViewer, AccessScope{Type: "domain", SpaceID: spaceID, DomainID: domainID}, "population test", viewer.ID)
	if err != nil {
		t.Fatal(err)
	}
	afterGrant, err := module.ClassifyDomainAccessPopulation(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if afterGrant.Class != DomainAccessPopulationHomogeneous {
		t.Fatalf("coarse domain role classified as %q", afterGrant.Class)
	}
	if afterGrant.MembershipPolicyFingerprint != before.MembershipPolicyFingerprint {
		t.Fatal("coarse authorization mutation changed the physical membership contract")
	}
	if afterGrant.AuthorizationRevision == before.AuthorizationRevision {
		t.Fatal("authorization revision did not change after graph-read grant")
	}
	if _, err := module.RevokeRole(ctx, viewer.ID, binding.ID, viewer.ID); err != nil {
		t.Fatal(err)
	}
	afterRevoke, err := module.ClassifyDomainAccessPopulation(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if afterRevoke.Class != DomainAccessPopulationHomogeneous || afterRevoke.AuthorizationRevision == afterGrant.AuthorizationRevision {
		t.Fatalf("classification after revoke = %#v", afterRevoke)
	}
}

func TestClassifyDomainAccessPopulationFailsClosedForFineScope(t *testing.T) {
	module, ctx := newTestModule(t)
	spaceID := "00000000-0000-0000-0000-000000000201"
	domainID := "00000000-0000-0000-0000-000000000202"
	viewer, err := module.CreatePrincipal(ctx, CreatePrincipalInput{Username: "fine-viewer", Password: "viewer-pass", LoginEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := module.GrantCapability(ctx, viewer.ID, "graph.read", AccessScope{Type: "node", SpaceID: spaceID, DomainID: domainID}, "fine-grained test", viewer.ID); err != nil {
		t.Fatal(err)
	}
	classification, err := module.ClassifyDomainAccessPopulation(ctx, spaceID, domainID)
	if err != nil {
		t.Fatal(err)
	}
	if classification.Class != DomainAccessPopulationFineGrained {
		t.Fatalf("classification = %#v, want FINE_GRAINED", classification)
	}
	otherDomain, err := module.ClassifyDomainAccessPopulation(ctx, spaceID, "00000000-0000-0000-0000-000000000203")
	if err != nil {
		t.Fatal(err)
	}
	if otherDomain.Class != DomainAccessPopulationHomogeneous {
		t.Fatalf("unrelated domain classification = %#v", otherDomain)
	}
}
