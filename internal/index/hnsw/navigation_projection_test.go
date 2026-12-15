package hnsw

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"reflect"
	"testing"
)

func TestNavigationProjectionDeterministicGolden(t *testing.T) {
	projection, err := newNavigationProjection(7, 4, "phase6h8-fixture-configuration")
	if err != nil {
		t.Fatal(err)
	}
	input := []float32{1, -2, 3.5, -4.25, 0.5, 7, -1.5}
	original := append([]float32(nil), input...)
	projected, err := projection.project(input)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := quantizeSignedInt8Navigation(projected)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(input, original) {
		t.Fatalf("projection mutated input: got %v want %v", input, original)
	}
	if projection.paddedDimensions != 8 || len(projection.signs) != 7 || len(projection.coordinates) != 4 || len(projected) != 4 || len(encoded.values) != 4 {
		t.Fatalf("projection shape = %+v projected=%v encoded=%+v", projection, projected, encoded)
	}
	if got, want := navigationProjectionFixtureDigest(projection, projected, encoded), "d7a3125140d2a94be2b2d117c73237e408bc9488534dee23e62a1815e6424d3a"; got != want {
		t.Fatalf("navigation projection fixture digest = %s, want %s; projected=%v signs=%v coordinates=%v scale=%v values=%v", got, want, projected, projection.signs, projection.coordinates, encoded.scale, encoded.values)
	}

	repeated, err := newNavigationProjection(7, 4, "phase6h8-fixture-configuration")
	if err != nil {
		t.Fatal(err)
	}
	repeatedProjected, err := repeated.project(input)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(projection.signs, repeated.signs) || !reflect.DeepEqual(projection.coordinates, repeated.coordinates) || !reflect.DeepEqual(projected, repeatedProjected) {
		t.Fatalf("projection is not deterministic: first=%+v %v second=%+v %v", projection, projected, repeated, repeatedProjected)
	}
	changed, err := newNavigationProjection(7, 4, "phase6h8-other-configuration")
	if err != nil {
		t.Fatal(err)
	}
	changedProjected, err := changed.project(input)
	if err != nil {
		t.Fatal(err)
	}
	if reflect.DeepEqual(projected, changedProjected) {
		t.Fatalf("different configuration fingerprint produced the same projection: %v", projected)
	}
}

func TestNavigationProjectionValidatesDimensionsWorkspaceAndFiniteValues(t *testing.T) {
	for _, test := range []struct {
		input, output int
		fingerprint   string
	}{
		{input: 0, output: 1, fingerprint: "x"},
		{input: int(MaximumDimensions) + 1, output: 1, fingerprint: "x"},
		{input: 4, output: 0, fingerprint: "x"},
		{input: 4, output: 5, fingerprint: "x"},
		{input: 4, output: 2},
	} {
		if _, err := newNavigationProjection(test.input, test.output, test.fingerprint); err == nil {
			t.Fatalf("newNavigationProjection(%d, %d, %q) succeeded", test.input, test.output, test.fingerprint)
		}
	}
	projection, err := newNavigationProjection(3, 2, "validation-fixture")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := projection.project([]float32{1, 2}); err == nil {
		t.Fatal("projection accepted mismatched input dimensions")
	}
	if _, err := projection.project([]float32{1, float32(math.NaN()), 3}); err == nil {
		t.Fatal("projection accepted NaN")
	}
	if err := projection.projectInto([]float32{1, 2, 3}, make([]float32, 1), make([]float64, projection.paddedDimensions)); err == nil {
		t.Fatal("projection accepted mismatched output dimensions")
	}
	if err := projection.projectInto([]float32{1, 2, 3}, make([]float32, projection.outputDimensions), make([]float64, projection.paddedDimensions-1)); err == nil {
		t.Fatal("projection accepted mismatched workspace dimensions")
	}
	var missing *navigationProjection
	if _, err := missing.project([]float32{1}); err == nil {
		t.Fatal("nil projection accepted input")
	}
}

func TestSignedInt8NavigationEncodingUsesSymmetricBoundedCodes(t *testing.T) {
	encoded, err := quantizeSignedInt8Navigation([]float32{0, 1, -1, 0.5, -0.5})
	if err != nil {
		t.Fatal(err)
	}
	if want := []int8{0, 127, -127, 64, -64}; !reflect.DeepEqual(encoded.values, want) {
		t.Fatalf("signed-int8 values = %v, want %v", encoded.values, want)
	}
	if encoded.scale != float32(1.0/127.0) {
		t.Fatalf("signed-int8 scale = %v, want %v", encoded.scale, float32(1.0/127.0))
	}
	score, err := signedInt8NavigationScore(encoded, encoded)
	if err != nil {
		t.Fatal(err)
	}
	wantScore := float64(2*127*127+2*64*64) * float64(encoded.scale) * float64(encoded.scale)
	if score != wantScore {
		t.Fatalf("signed-int8 self score = %v, want %v", score, wantScore)
	}
	zero, err := quantizeSignedInt8Navigation([]float32{0, 0, 0})
	if err != nil {
		t.Fatal(err)
	}
	if zero.scale != 1 || !reflect.DeepEqual(zero.values, []int8{0, 0, 0}) {
		t.Fatalf("zero encoding = %+v", zero)
	}
	for _, values := range [][]float32{nil, {1, float32(math.Inf(1))}} {
		if _, err := quantizeSignedInt8Navigation(values); err == nil {
			t.Fatalf("quantization accepted %v", values)
		}
	}
	if _, err := signedInt8NavigationScore(encoded, zero); err == nil {
		t.Fatal("signed-int8 score accepted mismatched dimensions")
	}
	invalidScale := encoded
	invalidScale.scale = 0
	if _, err := signedInt8NavigationScore(invalidScale, encoded); err == nil {
		t.Fatal("signed-int8 score accepted invalid scale")
	}
}

func TestProjectedSignedInt8NavigationPreservesFixtureOrdering(t *testing.T) {
	projection, err := newNavigationProjection(8, 4, "ordering-fixture")
	if err != nil {
		t.Fatal(err)
	}
	query, err := projection.project([]float32{1, 2, 3, 4, -1, -2, -3, -4})
	if err != nil {
		t.Fatal(err)
	}
	near, err := projection.project([]float32{1, 2, 3, 4, -1, -2, -3, -3.5})
	if err != nil {
		t.Fatal(err)
	}
	far, err := projection.project([]float32{-4, -3, -2, -1, 4, 3, 2, 1})
	if err != nil {
		t.Fatal(err)
	}
	queryEncoded, err := quantizeSignedInt8Navigation(query)
	if err != nil {
		t.Fatal(err)
	}
	nearEncoded, err := quantizeSignedInt8Navigation(near)
	if err != nil {
		t.Fatal(err)
	}
	farEncoded, err := quantizeSignedInt8Navigation(far)
	if err != nil {
		t.Fatal(err)
	}
	nearScore, err := signedInt8NavigationScore(queryEncoded, nearEncoded)
	if err != nil {
		t.Fatal(err)
	}
	farScore, err := signedInt8NavigationScore(queryEncoded, farEncoded)
	if err != nil {
		t.Fatal(err)
	}
	if nearScore <= farScore {
		t.Fatalf("projected signed-int8 ordering near=%v far=%v query=%v nearVector=%v farVector=%v", nearScore, farScore, query, near, far)
	}
}

func navigationProjectionFixtureDigest(projection *navigationProjection, projected []float32, encoded signedInt8NavigationVector) string {
	hasher := sha256.New()
	var raw [8]byte
	binary.LittleEndian.PutUint32(raw[:4], uint32(projection.inputDimensions))
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], uint32(projection.outputDimensions))
	_, _ = hasher.Write(raw[:4])
	binary.LittleEndian.PutUint32(raw[:4], uint32(projection.paddedDimensions))
	_, _ = hasher.Write(raw[:4])
	for _, sign := range projection.signs {
		_, _ = hasher.Write([]byte{byte(sign)})
	}
	for _, coordinate := range projection.coordinates {
		binary.LittleEndian.PutUint32(raw[:4], coordinate)
		_, _ = hasher.Write(raw[:4])
	}
	for _, value := range projected {
		binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(value))
		_, _ = hasher.Write(raw[:4])
	}
	binary.LittleEndian.PutUint32(raw[:4], math.Float32bits(encoded.scale))
	_, _ = hasher.Write(raw[:4])
	for _, value := range encoded.values {
		_, _ = hasher.Write([]byte{byte(value)})
	}
	return hex.EncodeToString(hasher.Sum(nil))
}
