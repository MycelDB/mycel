package numerical

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
)

const (
	MaximumDimensions = 8192
	UnitL2Tolerance   = 1e-4
)

type RawMetricOrientation string

const (
	RawMetricHigherIsBetter RawMetricOrientation = "HIGHER_IS_BETTER"
	RawMetricLowerIsBetter  RawMetricOrientation = "LOWER_IS_BETTER"
)

type Score struct {
	RelevanceScore       float64
	RawMetricValue       float64
	RawMetricOrientation RawMetricOrientation
}

// CanonicalScorer pins one validated query vector and immutable embedding type
// contract for repeated exact scoring. Candidate vectors are still decoded and
// validated independently from their authoritative Float32 bytes.
type CanonicalScorer struct {
	embeddingType catalogmodel.EmbeddingType
	query         []float32
}

func NewCanonicalScorer(embeddingType catalogmodel.EmbeddingType, queryRaw []byte) (*CanonicalScorer, error) {
	query, err := DecodeAndValidate(embeddingType, queryRaw)
	if err != nil {
		return nil, fmt.Errorf("invalid query vector: %w", err)
	}
	return &CanonicalScorer{embeddingType: embeddingType, query: query}, nil
}

func (s *CanonicalScorer) Score(candidateRaw []byte) (Score, error) {
	if s == nil {
		return Score{}, errors.New("canonical scorer is nil")
	}
	candidate, err := DecodeAndValidate(s.embeddingType, candidateRaw)
	if err != nil {
		return Score{}, fmt.Errorf("invalid candidate vector: %w", err)
	}
	return canonicalScoreDecoded(s.embeddingType, s.query, candidate)
}

func ValidateContract(embeddingType catalogmodel.EmbeddingType) error {
	if embeddingType.Dimensions == 0 || embeddingType.Dimensions > MaximumDimensions {
		return fmt.Errorf("embedding dimensions must be between 1 and %d", MaximumDimensions)
	}
	contract := embeddingType.NumericalContract
	if contract.ComponentFormat != catalogmodel.ComponentFloat32 {
		return errors.New("only FLOAT32 embedding components are supported")
	}
	switch contract.Metric {
	case catalogmodel.MetricCosine, catalogmodel.MetricInnerProduct, catalogmodel.MetricSquaredL2:
	default:
		return errors.New("embedding metric is required")
	}
	switch contract.Normalization {
	case catalogmodel.NormalizationNone:
		if contract.UnitL2Tolerance != 0 && contract.UnitL2Tolerance != UnitL2Tolerance {
			return errors.New("non-unit embedding types must not change the unit L2 tolerance")
		}
	case catalogmodel.NormalizationUnitL2:
		if contract.UnitL2Tolerance != UnitL2Tolerance {
			return errors.New("UNIT_L2 embedding types require tolerance 1e-4")
		}
	default:
		return errors.New("embedding normalization is required")
	}
	if !contract.PreserveFiniteSubnormals {
		return errors.New("embedding contract must preserve finite Float32 subnormals")
	}
	if !contract.PreserveSignedZeroBytes {
		return errors.New("embedding contract must preserve signed-zero bytes")
	}
	return nil
}

// EncodeFloat64 rounds each finite component exactly once to IEEE-754 Float32
// using the Go conversion's round-to-nearest, ties-to-even semantics and returns
// the exact little-endian bytes. Values that overflow Float32 are rejected.
func EncodeFloat64(values []float64) ([]byte, error) {
	if len(values) == 0 || len(values) > MaximumDimensions {
		return nil, fmt.Errorf("vector dimensions must be between 1 and %d", MaximumDimensions)
	}
	out := make([]byte, len(values)*4)
	for i, value := range values {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, fmt.Errorf("vector component %d is not finite", i)
		}
		converted := float32(value)
		if math.IsInf(float64(converted), 0) {
			return nil, fmt.Errorf("vector component %d overflows Float32", i)
		}
		binary.LittleEndian.PutUint32(out[i*4:], math.Float32bits(converted))
	}
	return out, nil
}

// EncodeL2NormalizedFloat64 performs explicitly requested L2 normalization in
// Float64, then rounds each normalized value exactly once to Float32.
func EncodeL2NormalizedFloat64(values []float64) ([]byte, error) {
	if len(values) == 0 || len(values) > MaximumDimensions {
		return nil, fmt.Errorf("vector dimensions must be between 1 and %d", MaximumDimensions)
	}
	var norm2 float64
	for i, value := range values {
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, fmt.Errorf("vector component %d is not finite", i)
		}
		norm2 = math.FMA(value, value, norm2)
	}
	if norm2 == 0 {
		return nil, errors.New("cannot normalize a zero vector")
	}
	norm := math.Sqrt(norm2)
	normalized := make([]float64, len(values))
	for i, value := range values {
		normalized[i] = value / norm
	}
	return EncodeFloat64(normalized)
}

// DecodeAndValidate returns exact Float32 components after validating the
// immutable embedding type contract and accepted numerical rules.
func DecodeAndValidate(embeddingType catalogmodel.EmbeddingType, raw []byte) ([]float32, error) {
	if err := ValidateContract(embeddingType); err != nil {
		return nil, err
	}
	expectedBytes := int(embeddingType.Dimensions) * 4
	if len(raw) != expectedBytes {
		return nil, fmt.Errorf("vector has %d bytes; expected %d", len(raw), expectedBytes)
	}
	values := make([]float32, embeddingType.Dimensions)
	var norm2 float64
	for i := range values {
		value := math.Float32frombits(binary.LittleEndian.Uint32(raw[i*4:]))
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return nil, fmt.Errorf("vector component %d is not finite", i)
		}
		values[i] = value
		asFloat64 := float64(value)
		norm2 = math.FMA(asFloat64, asFloat64, norm2)
	}
	if embeddingType.NumericalContract.Normalization == catalogmodel.NormalizationUnitL2 {
		norm := math.Sqrt(norm2)
		if math.Abs(norm-1) > UnitL2Tolerance {
			return nil, fmt.Errorf("UNIT_L2 vector norm %.17g exceeds tolerance %.1e", norm, UnitL2Tolerance)
		}
	}
	if norm2 == 0 && (embeddingType.NumericalContract.Metric == catalogmodel.MetricCosine || embeddingType.NumericalContract.Normalization == catalogmodel.NormalizationUnitL2) {
		return nil, errors.New("zero vector is invalid for cosine or UNIT_L2 embeddings")
	}
	return values, nil
}

// CanonicalScore computes the accepted ascending-dimension Float64-FMA
// reference. Public relevance is always higher-is-better.
func CanonicalScore(embeddingType catalogmodel.EmbeddingType, queryRaw, candidateRaw []byte) (Score, error) {
	scorer, err := NewCanonicalScorer(embeddingType, queryRaw)
	if err != nil {
		return Score{}, err
	}
	return scorer.Score(candidateRaw)
}

func canonicalScoreDecoded(embeddingType catalogmodel.EmbeddingType, query, candidate []float32) (Score, error) {
	switch embeddingType.NumericalContract.Metric {
	case catalogmodel.MetricInnerProduct:
		var dot float64
		for i := range query {
			dot = math.FMA(float64(query[i]), float64(candidate[i]), dot)
		}
		dot = canonicalZero(dot)
		return Score{RelevanceScore: dot, RawMetricValue: dot, RawMetricOrientation: RawMetricHigherIsBetter}, nil
	case catalogmodel.MetricSquaredL2:
		var distance float64
		for i := range query {
			difference := float64(query[i]) - float64(candidate[i])
			distance = math.FMA(difference, difference, distance)
		}
		distance = canonicalZero(distance)
		return Score{RelevanceScore: canonicalZero(-distance), RawMetricValue: distance, RawMetricOrientation: RawMetricLowerIsBetter}, nil
	case catalogmodel.MetricCosine:
		var dot, queryNorm2, candidateNorm2 float64
		for i := range query {
			q := float64(query[i])
			c := float64(candidate[i])
			dot = math.FMA(q, c, dot)
			queryNorm2 = math.FMA(q, q, queryNorm2)
			candidateNorm2 = math.FMA(c, c, candidateNorm2)
		}
		value := dot / (math.Sqrt(queryNorm2) * math.Sqrt(candidateNorm2))
		tolerance := cosineTolerance(len(query))
		if value > 1 {
			if value-1 > tolerance {
				return Score{}, fmt.Errorf("cosine score %.17g exceeds upper tolerance", value)
			}
			value = 1
		} else if value < -1 {
			if -1-value > tolerance {
				return Score{}, fmt.Errorf("cosine score %.17g exceeds lower tolerance", value)
			}
			value = -1
		}
		value = canonicalZero(value)
		return Score{RelevanceScore: value, RawMetricValue: value, RawMetricOrientation: RawMetricHigherIsBetter}, nil
	default:
		return Score{}, errors.New("embedding metric is required")
	}
}

func cosineTolerance(dimensions int) float64 {
	return math.Max(1e-12, 64*float64(dimensions)*math.Pow(2, -52))
}

func canonicalZero(value float64) float64 {
	if value == 0 {
		return 0
	}
	return value
}
