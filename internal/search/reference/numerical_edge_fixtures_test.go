package reference_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

type numericalEdgeFixture struct {
	SchemaVersion          int                  `json:"schema_version"`
	NormalizationTolerance float64              `json:"normalization_tolerance"`
	NormalizationCases     []normalizationCase  `json:"normalization_cases"`
	InvalidVectors         []invalidVectorCase  `json:"invalid_vectors"`
	GeneratedScoreCases    []generatedScoreCase `json:"generated_score_cases"`
	ToleranceCases         []toleranceCase      `json:"tolerance_cases"`
}

type normalizationCase struct {
	Name          string    `json:"name"`
	Vector        []float64 `json:"vector"`
	ExpectedValid bool      `json:"expected_valid"`
}

type invalidVectorCase struct {
	Name      string           `json:"name"`
	Values    []string         `json:"values"`
	Generator *vectorGenerator `json:"generator"`
	Metric    string           `json:"metric"`
	Reason    string           `json:"reason"`
}

type generatedScoreCase struct {
	Name                   string          `json:"name"`
	Dimension              int             `json:"dimension"`
	Query                  vectorGenerator `json:"query"`
	Candidate              vectorGenerator `json:"candidate"`
	Metric                 string          `json:"metric"`
	ExpectedScore          float64         `json:"expected_score"`
	Threshold              float64         `json:"threshold"`
	ExpectedThresholdMatch bool            `json:"expected_threshold_match"`
}

type vectorGenerator struct {
	Kind      string    `json:"kind"`
	Dimension int       `json:"dimension"`
	Value     float64   `json:"value"`
	Values    []float64 `json:"values"`
}

type toleranceCase struct {
	Metric           string  `json:"metric"`
	Dimension        int     `json:"dimension"`
	Scale            float64 `json:"scale"`
	MinimumTolerance float64 `json:"minimum_tolerance"`
}

func TestNumericalEdgeContractFixture(t *testing.T) {
	fixture := loadNumericalEdgeFixture(t)
	if fixture.SchemaVersion != 1 {
		t.Fatalf("schema version = %d, want 1", fixture.SchemaVersion)
	}

	for _, tc := range fixture.NormalizationCases {
		t.Run("normalization/"+tc.Name, func(t *testing.T) {
			vector := canonicalVector(tc.Vector)
			normSquared := 0.0
			for _, value := range vector {
				normSquared = math.FMA(value, value, normSquared)
			}
			valid := math.Abs(math.Sqrt(normSquared)-1) <= fixture.NormalizationTolerance
			if valid != tc.ExpectedValid {
				t.Fatalf("valid = %v, want %v (norm %.18g)", valid, tc.ExpectedValid, math.Sqrt(normSquared))
			}
		})
	}

	for _, tc := range fixture.InvalidVectors {
		t.Run("invalid/"+tc.Name, func(t *testing.T) {
			values := parseInvalidVector(t, tc)
			reason := validateFixtureVector(values, tc.Metric)
			if reason != tc.Reason {
				t.Fatalf("reason = %q, want %q", reason, tc.Reason)
			}
		})
	}

	for _, tc := range fixture.GeneratedScoreCases {
		t.Run("score/"+tc.Name, func(t *testing.T) {
			query := generateFixtureVector(t, tc.Query, tc.Dimension)
			candidate := generateFixtureVector(t, tc.Candidate, tc.Dimension)
			score := canonicalVectorScore(tc.Metric, query, candidate)
			assertClose(t, score, tc.ExpectedScore, 1e-12)
			if matched := score >= tc.Threshold; matched != tc.ExpectedThresholdMatch {
				t.Fatalf("threshold match = %v, want %v", matched, tc.ExpectedThresholdMatch)
			}
		})
	}

	for _, tc := range fixture.ToleranceCases {
		t.Run("tolerance/"+tc.Metric, func(t *testing.T) {
			tolerance := canonicalMetricTolerance(tc)
			if tolerance < tc.MinimumTolerance {
				t.Fatalf("tolerance = %.18g, want at least %.18g", tolerance, tc.MinimumTolerance)
			}
		})
	}
}

func parseInvalidVector(t *testing.T, tc invalidVectorCase) []float64 {
	t.Helper()
	if tc.Generator != nil {
		return generateFixtureVector(t, *tc.Generator, tc.Generator.Dimension)
	}
	values := make([]float64, len(tc.Values))
	for index, raw := range tc.Values {
		value, err := strconv.ParseFloat(raw, 64)
		if err != nil {
			t.Fatalf("parse %q: %v", raw, err)
		}
		values[index] = value
	}
	return values
}

func validateFixtureVector(values []float64, metric string) string {
	if len(values) == 0 || len(values) > 8192 {
		return "VECTOR_DIMENSION_INVALID"
	}
	normSquared := 0.0
	for _, value := range values {
		rounded := float32(value)
		if math.IsNaN(value) || math.IsInf(value, 0) || math.IsInf(float64(rounded), 0) {
			return "VECTOR_VALUE_NON_FINITE"
		}
		normSquared = math.FMA(float64(rounded), float64(rounded), normSquared)
	}
	if metric == "cosine" && normSquared == 0 {
		return "VECTOR_NORMALIZATION_INVALID"
	}
	return ""
}

func generateFixtureVector(t *testing.T, generator vectorGenerator, dimension int) []float64 {
	t.Helper()
	if dimension <= 0 {
		t.Fatalf("invalid generated dimension %d", dimension)
	}
	values := make([]float64, dimension)
	switch generator.Kind {
	case "constant":
		for index := range values {
			values[index] = float64(float32(generator.Value))
		}
	case "literal":
		if len(generator.Values) != dimension {
			t.Fatalf("literal values = %d, want %d", len(generator.Values), dimension)
		}
		copy(values, canonicalVector(generator.Values))
	default:
		t.Fatalf("unsupported vector generator %q", generator.Kind)
	}
	return values
}

func canonicalMetricTolerance(tc toleranceCase) float64 {
	epsilon64 := math.Nextafter(1, 2) - 1
	switch tc.Metric {
	case "inner_product", "negative_squared_l2":
		return math.Max(1e-12, 32*float64(tc.Dimension)*epsilon64*tc.Scale)
	case "cosine":
		return math.Max(1e-12, 64*float64(tc.Dimension)*epsilon64)
	default:
		return math.NaN()
	}
}

func loadNumericalEdgeFixture(t *testing.T) numericalEdgeFixture {
	t.Helper()
	path := filepath.Join("testdata", "numerical_edge_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture numericalEdgeFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return fixture
}
