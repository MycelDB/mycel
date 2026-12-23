package principal

import "testing"

func TestCanonicalCapabilityPreservesSemanticManage(t *testing.T) {
	if got := CanonicalCapability("semantic.manage"); got != "semantic.manage" {
		t.Fatalf("CanonicalCapability(semantic.manage) = %q, want semantic.manage", got)
	}
	if got := CanonicalCapability("CAPABILITY_SEMANTIC_SEARCH"); got != "semantic.search" {
		t.Fatalf("CanonicalCapability(CAPABILITY_SEMANTIC_SEARCH) = %q, want semantic.search", got)
	}
	if got := CanonicalCapability("CAPABILITY_USAGE_DIAGNOSTIC_READ"); got != "usage.diagnostic.read" {
		t.Fatalf("CanonicalCapability(CAPABILITY_USAGE_DIAGNOSTIC_READ) = %q, want usage.diagnostic.read", got)
	}
	if got := CanonicalCapability("CAPABILITY_USAGE_RECONCILE"); got != "usage.reconcile" {
		t.Fatalf("CanonicalCapability(CAPABILITY_USAGE_RECONCILE) = %q, want usage.reconcile", got)
	}
	for input, want := range map[string]string{
		"CAPABILITY_INDEX_READ":        "index.read",
		"index.manage":                 "index.manage",
		"retrieval.execute":            "retrieval.execute",
		"retrieval.explain":            "retrieval.explain",
		"retrieval.maintenance.read":   "retrieval.maintenance.read",
		"retrieval.maintenance.manage": "retrieval.maintenance.manage",
		"retrieval.storage.inspect":    "retrieval.storage.inspect",
		"retrieval.storage.apply":      "retrieval.storage.apply",
	} {
		if got := CanonicalCapability(input); got != want {
			t.Fatalf("CanonicalCapability(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestSpaceRolesIncludeEmbeddingTypeReadForSemanticRetrieval(t *testing.T) {
	for _, role := range []string{RoleSpaceEditor, RoleSpaceViewer} {
		if !hasPolicyString(RoleCapabilities(role), "embedding.type.read") {
			t.Fatalf("%s capabilities do not include embedding.type.read", role)
		}
	}
}

func TestManagedGenerationRoleCanReadSpaceSecurityRevisions(t *testing.T) {
	caps := RoleCapabilities(RoleManagedGeneration)
	if !hasPolicyString(caps, "space.read") || !hasPolicyString(caps, "derived.data.read") || !hasPolicyString(caps, "embedding.set.write") {
		t.Fatalf("managed generation capabilities = %v", caps)
	}
}

func TestRoleCapabilitiesIncludeSemanticManage(t *testing.T) {
	caps := RoleCapabilities(RoleSemanticAdmin)
	if !hasPolicyString(caps, "semantic.search") || !hasPolicyString(caps, "semantic.manage") || !hasPolicyString(caps, "index.manage") || !hasPolicyString(caps, "retrieval.execute") || !hasPolicyString(caps, "retrieval.explain") {
		t.Fatalf("semantic admin capabilities = %v, want semantic, index, and retrieval capabilities", caps)
	}
	maintenance := RoleCapabilities(RoleSemanticMaintenance)
	for _, want := range []string{"retrieval.maintenance.read", "retrieval.maintenance.manage", "retrieval.storage.inspect", "retrieval.storage.apply"} {
		if !hasPolicyString(maintenance, want) {
			t.Fatalf("semantic maintenance capabilities = %v, missing %q", maintenance, want)
		}
	}
}

func hasPolicyString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
