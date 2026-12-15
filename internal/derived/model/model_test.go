package model

import (
	"encoding/json"
	"testing"
)

func TestCanonicalEqualNormalizesNumbersMapsAndEmptyCollections(t *testing.T) {
	left := map[string]any{"count": int64(1), "nested": map[string]any{"b": []any{}, "a": nil}}
	right := map[string]any{"nested": map[string]any{"a": nil, "b": []string{}}, "count": json.Number("1.0")}
	if !CanonicalEqual(left, right) {
		t.Fatalf("logically equal values differ: %#v %#v", left, right)
	}
	leftFingerprint, err := CanonicalFingerprint(left)
	if err != nil {
		t.Fatal(err)
	}
	rightFingerprint, err := CanonicalFingerprint(right)
	if err != nil {
		t.Fatal(err)
	}
	if leftFingerprint != rightFingerprint {
		t.Fatalf("fingerprint mismatch: %s != %s", leftFingerprint, rightFingerprint)
	}
	if CanonicalEqual([]any{"a", "b"}, []any{"b", "a"}) {
		t.Fatal("array ordering must be significant")
	}
}

func TestDataRefKeyRoundTrip(t *testing.T) {
	ref := DataRef{EntityKind: EntityKindNode, EntityID: "11111111-1111-1111-1111-111111111111", Kind: DataKindProperty, FieldID: "22222222-2222-2222-2222-222222222222", Subpath: "/name"}
	if err := ref.Validate(); err != nil {
		t.Fatal(err)
	}
	decoded, err := ParseDataRefKey(ref.Key())
	if err != nil {
		t.Fatal(err)
	}
	if decoded != ref {
		t.Fatalf("decoded = %#v, want %#v", decoded, ref)
	}
}
