package cmd

import (
	"strings"
	"testing"

	"github.com/myceldb/mycel/internal/userbackup/archive"
)

func TestValidateRemovedDomainSemanticModesAcceptsLegacyNormalDefault(t *testing.T) {
	backup := &archive.Archive{Manifest: archive.Manifest{Spaces: []archive.Space{{Domains: []archive.Domain{
		{Key: "empty"},
		{Key: "normal", SemanticMode: "DOMAIN_SEMANTIC_MODE_NORMAL"},
	}}}}}
	if err := validateRemovedDomainSemanticModes(backup); err != nil {
		t.Fatalf("validateRemovedDomainSemanticModes() error = %v", err)
	}
}

func TestValidateRemovedDomainSemanticModesFailsBeforeRestoreForNonDefaultShortcut(t *testing.T) {
	backup := &archive.Archive{Manifest: archive.Manifest{Spaces: []archive.Space{{Domains: []archive.Domain{{Key: "private", SemanticMode: "DOMAIN_SEMANTIC_MODE_DISABLED"}}}}}}
	err := validateRemovedDomainSemanticModes(backup)
	if err == nil {
		t.Fatal("validateRemovedDomainSemanticModes() succeeded")
	}
	for _, want := range []string{"private", "DOMAIN_SEMANTIC_MODE_DISABLED", "embedding definitions, indexes, and search profiles"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not contain %q", err, want)
		}
	}
}
