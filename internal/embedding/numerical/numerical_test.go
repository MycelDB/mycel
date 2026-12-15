package numerical

import (
	"encoding/binary"
	"math"
	"testing"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

func embeddingType(metric catalogmodel.Metric, normalization catalogmodel.Normalization, dimensions uint32) catalogmodel.EmbeddingType {
	tolerance := 0.0
	if normalization == catalogmodel.NormalizationUnitL2 {
		tolerance = UnitL2Tolerance
	}
	return catalogmodel.EmbeddingType{
		Dimensions: dimensions,
		NumericalContract: catalogmodel.NumericalContract{
			ComponentFormat:          catalogmodel.ComponentFloat32,
			Metric:                   metric,
			Normalization:            normalization,
			PreserveFiniteSubnormals: true,
			PreserveSignedZeroBytes:  true,
			UnitL2Tolerance:          tolerance,
		},
	}
}

func mustEncode(t *testing.T, values ...float64) []byte {
	t.Helper()
	raw, err := EncodeFloat64(values)
	if err != nil {
		t.Fatalf("EncodeFloat64() error = %v", err)
	}
	return raw
}

func TestEncodeFloat64UsesTiesToEven(t *testing.T) {
	midpointToEvenOne := 1 + math.Ldexp(1, -24)
	raw, err := EncodeFloat64([]float64{midpointToEvenOne})
	if err != nil {
		t.Fatalf("EncodeFloat64() error = %v", err)
	}
	if got := binary.LittleEndian.Uint32(raw); got != math.Float32bits(1) {
		t.Fatalf("encoded bits = %#x, want %#x", got, math.Float32bits(1))
	}

	midpointAboveOdd := 1 + 3*math.Ldexp(1, -24)
	raw, err = EncodeFloat64([]float64{midpointAboveOdd})
	if err != nil {
		t.Fatalf("EncodeFloat64() second error = %v", err)
	}
	want := math.Float32bits(math.Float32frombits(math.Float32bits(1) + 2))
	if got := binary.LittleEndian.Uint32(raw); got != want {
		t.Fatalf("encoded odd midpoint bits = %#x, want %#x", got, want)
	}
}

func TestEncodeFloat64PreservesSignedZeroAndSubnormal(t *testing.T) {
	raw, err := EncodeFloat64([]float64{math.Copysign(0, -1), float64(math.SmallestNonzeroFloat32)})
	if err != nil {
		t.Fatalf("EncodeFloat64() error = %v", err)
	}
	if got := binary.LittleEndian.Uint32(raw[:4]); got != 0x80000000 {
		t.Fatalf("negative zero bits = %#x", got)
	}
	if got := binary.LittleEndian.Uint32(raw[4:]); got != 1 {
		t.Fatalf("subnormal bits = %#x, want 0x1", got)
	}
}

func TestEncodeFloat64RejectsNonFiniteAndOverflow(t *testing.T) {
	for _, values := range [][]float64{{math.NaN()}, {math.Inf(1)}, {float64(math.MaxFloat32) * 2}} {
		if _, err := EncodeFloat64(values); err == nil {
			t.Fatalf("EncodeFloat64(%v) error = nil", values)
		}
	}
}

func TestDecodeAndValidateNumericalBoundaries(t *testing.T) {
	cosine := embeddingType(catalogmodel.MetricCosine, catalogmodel.NormalizationNone, 2)
	if _, err := DecodeAndValidate(cosine, mustEncode(t, 0, math.Copysign(0, -1))); err == nil {
		t.Fatal("DecodeAndValidate() accepted zero cosine vector")
	}
	innerProduct := embeddingType(catalogmodel.MetricInnerProduct, catalogmodel.NormalizationNone, 2)
	if _, err := DecodeAndValidate(innerProduct, mustEncode(t, 0, math.Copysign(0, -1))); err != nil {
		t.Fatalf("DecodeAndValidate() rejected zero inner-product vector: %v", err)
	}
	if _, err := DecodeAndValidate(innerProduct, []byte{0, 0, 0, 0}); err == nil {
		t.Fatal("DecodeAndValidate() accepted wrong dimensions")
	}
}

func TestEncodeL2NormalizedFloat64RoundsThenValidates(t *testing.T) {
	raw, err := EncodeL2NormalizedFloat64([]float64{3, 4})
	if err != nil {
		t.Fatalf("EncodeL2NormalizedFloat64() error = %v", err)
	}
	typeContract := embeddingType(catalogmodel.MetricCosine, catalogmodel.NormalizationUnitL2, 2)
	if _, err := DecodeAndValidate(typeContract, raw); err != nil {
		t.Fatalf("DecodeAndValidate() normalized vector error = %v", err)
	}
	if _, err := EncodeL2NormalizedFloat64([]float64{0, 0}); err == nil {
		t.Fatal("EncodeL2NormalizedFloat64() accepted zero vector")
	}
}

func TestCanonicalScoreMetrics(t *testing.T) {
	query := mustEncode(t, 1, 2)
	candidate := mustEncode(t, 3, 4)

	inner, err := CanonicalScore(embeddingType(catalogmodel.MetricInnerProduct, catalogmodel.NormalizationNone, 2), query, candidate)
	if err != nil {
		t.Fatalf("CanonicalScore(inner product) error = %v", err)
	}
	if inner.RelevanceScore != 11 || inner.RawMetricValue != 11 || inner.RawMetricOrientation != RawMetricHigherIsBetter {
		t.Fatalf("inner product score = %+v", inner)
	}

	l2, err := CanonicalScore(embeddingType(catalogmodel.MetricSquaredL2, catalogmodel.NormalizationNone, 2), query, candidate)
	if err != nil {
		t.Fatalf("CanonicalScore(squared L2) error = %v", err)
	}
	if l2.RelevanceScore != -8 || l2.RawMetricValue != 8 || l2.RawMetricOrientation != RawMetricLowerIsBetter {
		t.Fatalf("squared L2 score = %+v", l2)
	}

	cosine, err := CanonicalScore(embeddingType(catalogmodel.MetricCosine, catalogmodel.NormalizationNone, 2), mustEncode(t, 1, 0), mustEncode(t, 0, 1))
	if err != nil {
		t.Fatalf("CanonicalScore(cosine) error = %v", err)
	}
	if cosine.RelevanceScore != 0 || math.Signbit(cosine.RelevanceScore) {
		t.Fatalf("cosine score = %v, want canonical +0", cosine.RelevanceScore)
	}
}

func TestCanonicalScorerMatchesOneShotReference(t *testing.T) {
	typeContract := embeddingType(catalogmodel.MetricInnerProduct, catalogmodel.NormalizationNone, 3)
	query := mustEncode(t, 1e10, 1, -1e10)
	candidate := mustEncode(t, 1, 1, 1)
	oneShot, err := CanonicalScore(typeContract, query, candidate)
	if err != nil {
		t.Fatal(err)
	}
	scorer, err := NewCanonicalScorer(typeContract, query)
	if err != nil {
		t.Fatal(err)
	}
	reused, err := scorer.Score(candidate)
	if err != nil {
		t.Fatal(err)
	}
	if reused != oneShot || reused.RelevanceScore != 1 {
		t.Fatalf("reused=%+v oneShot=%+v", reused, oneShot)
	}
}

func TestValidateContractRequiresPreservedSubnormalsAndSignedZero(t *testing.T) {
	typeContract := embeddingType(catalogmodel.MetricCosine, catalogmodel.NormalizationNone, 2)
	typeContract.NumericalContract.PreserveFiniteSubnormals = false
	if err := ValidateContract(typeContract); err == nil {
		t.Fatal("ValidateContract() accepted flushable subnormal contract")
	}
	typeContract = embeddingType(catalogmodel.MetricCosine, catalogmodel.NormalizationNone, 2)
	typeContract.NumericalContract.PreserveSignedZeroBytes = false
	if err := ValidateContract(typeContract); err == nil {
		t.Fatal("ValidateContract() accepted signed-zero-loss contract")
	}
}
