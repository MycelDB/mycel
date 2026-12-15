package model

import "testing"

func TestEqualDimensionsWithDifferentSpaceIDAreIncompatible(t *testing.T) {
	contract := NumericalContract{ComponentFormat: ComponentFloat32, Metric: MetricCosine, Normalization: NormalizationNone, PreserveFiniteSubnormals: true, PreserveSignedZeroBytes: true, UnitL2Tolerance: 1e-4}
	left := EmbeddingType{SpaceID: "space-a", Dimensions: 1536, NumericalContract: contract}
	right := EmbeddingType{SpaceID: "space-b", Dimensions: 1536, NumericalContract: contract}
	if StructurallyCompatible(left, right) {
		t.Fatal("equal dimensions with different space identity were treated as compatible")
	}
	right.SpaceID = left.SpaceID
	if !StructurallyCompatible(left, right) {
		t.Fatal("identical space and numerical contracts were treated as incompatible")
	}
}
