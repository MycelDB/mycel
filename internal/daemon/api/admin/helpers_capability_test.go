package admin

import (
	"testing"

	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
)

func TestCapabilityFromInternalIncludesSearchProfilesAndRetrievalStorage(t *testing.T) {
	t.Parallel()

	cases := map[string]commonv1.Capability{
		"search.profile.read":       commonv1.Capability_CAPABILITY_SEARCH_PROFILE_READ,
		"search.profile.manage":     commonv1.Capability_CAPABILITY_SEARCH_PROFILE_MANAGE,
		"search.profile.execute":    commonv1.Capability_CAPABILITY_SEARCH_PROFILE_EXECUTE,
		"retrieval.storage.inspect": commonv1.Capability_CAPABILITY_RETRIEVAL_STORAGE_INSPECT,
		"retrieval.storage.apply":   commonv1.Capability_CAPABILITY_RETRIEVAL_STORAGE_APPLY,
	}
	for internal, want := range cases {
		if got := capabilityFromInternal(internal); got != want {
			t.Fatalf("capabilityFromInternal(%q)=%v want %v", internal, got, want)
		}
	}
}
