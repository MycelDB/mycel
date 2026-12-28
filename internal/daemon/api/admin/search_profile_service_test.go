package admin

import (
	"strings"
	"testing"
)

func TestProfileDigestProtoRoundTripsOpaqueProfileDigest(t *testing.T) {
	for _, value := range []string{
		"sha256:" + strings.Repeat("a", 64),
		strings.Repeat("0123456789abcdef", 4),
	} {
		t.Run(value[:min(len(value), 12)], func(t *testing.T) {
			if got := profileDigestFromProto(profileDigestToProto(value)); got != value {
				t.Fatalf("profile digest round trip = %q, want %q", got, value)
			}
		})
	}
}
