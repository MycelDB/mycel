package reference_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

type coverageFixture struct {
	SchemaVersion            int              `json:"schema_version"`
	Defaults                 coverageDefaults `json:"defaults"`
	RequiredRevisionEvidence []string         `json:"required_revision_evidence"`
	Cases                    []coverageCase   `json:"cases"`
}

type coverageDefaults struct {
	PendingRevisionSpan                 int64 `json:"pending_revision_span"`
	LexicalCatchupDocuments             int64 `json:"lexical_catchup_documents"`
	LexicalCatchupBytes                 int64 `json:"lexical_catchup_bytes"`
	PendingExactVectors                 int64 `json:"pending_exact_vectors"`
	FullFallbackVectors                 int64 `json:"full_fallback_vectors"`
	FallbackMemoryBytes                 int64 `json:"fallback_memory_bytes"`
	WaitTimeoutMilliseconds             int64 `json:"wait_timeout_milliseconds"`
	InteractiveSnapshotRetentionSeconds int64 `json:"interactive_snapshot_retention_seconds"`
	InteractiveSnapshotRetentionMax     int64 `json:"interactive_snapshot_retention_max_seconds"`
	HistoricalReadRetentionSeconds      int64 `json:"historical_read_retention_seconds"`
	HistoricalReadRetentionMax          int64 `json:"historical_read_retention_max_seconds"`
}

type coverageCase struct {
	Name                string `json:"name"`
	Policy              string `json:"policy"`
	Path                string `json:"path"`
	PendingRevisionSpan int64  `json:"pending_revision_span"`
	PendingItems        int64  `json:"pending_items"`
	AuthoritativeBytes  int64  `json:"authoritative_bytes"`
	MissingEmbeddings   int64  `json:"missing_embeddings"`
	WaitMilliseconds    int64  `json:"wait_milliseconds"`
	SecurityPopulation  string `json:"security_population"`
	SnapshotAgeSeconds  int64  `json:"snapshot_age_seconds"`
	DisableFullFallback bool   `json:"disable_full_fallback"`
	ExpectedAction      string `json:"expected_action"`
	ExpectedReason      string `json:"expected_reason"`
}

func TestCoverageContractFixture(t *testing.T) {
	fixture := loadCoverageFixture(t)
	if fixture.SchemaVersion != 1 {
		t.Fatalf("schema version = %d, want 1", fixture.SchemaVersion)
	}
	assertCoverageDefaults(t, fixture.Defaults)
	assertRevisionEvidence(t, fixture.RequiredRevisionEvidence)

	reasonPattern := regexp.MustCompile(`^[A-Z][A-Z0-9_]*$`)
	seen := make(map[string]struct{}, len(fixture.Cases))
	for _, tc := range fixture.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			if _, exists := seen[tc.Name]; exists {
				t.Fatalf("duplicate case %q", tc.Name)
			}
			seen[tc.Name] = struct{}{}
			action, reason := evaluateCoverageFixture(fixture.Defaults, tc)
			if action != tc.ExpectedAction || reason != tc.ExpectedReason {
				t.Fatalf("decision = (%s, %s), want (%s, %s)", action, reason, tc.ExpectedAction, tc.ExpectedReason)
			}
			if reason != "" && !reasonPattern.MatchString(reason) {
				t.Fatalf("reason %q is not stable UPPER_SNAKE_CASE", reason)
			}
		})
	}
}

func evaluateCoverageFixture(defaults coverageDefaults, tc coverageCase) (string, string) {
	if tc.SnapshotAgeSeconds > defaults.HistoricalReadRetentionSeconds {
		return "FAIL", "SNAPSHOT_EXPIRED"
	}
	if tc.SecurityPopulation == "MIXED_ACL" {
		if tc.PendingItems > defaults.FullFallbackVectors {
			return "FAIL", "AUTHORIZED_FALLBACK_POPULATION_LIMIT_EXCEEDED"
		}
		if tc.AuthoritativeBytes > defaults.FallbackMemoryBytes {
			return "FAIL", "AUTHORIZED_FALLBACK_MEMORY_LIMIT_EXCEEDED"
		}
	}
	switch tc.Policy {
	case "INDEX_ONLY":
		return "SERVE_INDEX_ONLY", ""
	case "WAIT_FOR_INDEX":
		if tc.WaitMilliseconds > defaults.WaitTimeoutMilliseconds {
			return "FAIL", "INDEX_WAIT_TIMEOUT"
		}
		return "WAIT_FOR_COVERAGE", ""
	case "SNAPSHOT_COMPLETE":
		if tc.MissingEmbeddings > 0 && tc.PendingRevisionSpan == 0 && tc.PendingItems == 0 {
			return "SERVE_WITH_MISSING_EMBEDDINGS", ""
		}
		switch tc.Path {
		case "lexical":
			if tc.PendingItems > defaults.LexicalCatchupDocuments {
				return "FAIL", "LEXICAL_CATCHUP_DOCUMENT_LIMIT_EXCEEDED"
			}
			if tc.AuthoritativeBytes > defaults.LexicalCatchupBytes {
				return "FAIL", "LEXICAL_CATCHUP_BYTE_LIMIT_EXCEEDED"
			}
			return "LEXICAL_CATCHUP", ""
		case "vector":
			if tc.PendingRevisionSpan <= defaults.PendingRevisionSpan && tc.PendingItems <= defaults.PendingExactVectors && tc.AuthoritativeBytes <= defaults.FallbackMemoryBytes {
				return "PENDING_EXACT_SCAN", ""
			}
			if tc.DisableFullFallback {
				return "FAIL", "PENDING_EXACT_VECTOR_LIMIT_EXCEEDED"
			}
			if tc.PendingItems > defaults.FullFallbackVectors {
				return "FAIL", "VECTOR_FULL_FALLBACK_POPULATION_LIMIT_EXCEEDED"
			}
			if tc.AuthoritativeBytes > defaults.FallbackMemoryBytes {
				return "FAIL", "VECTOR_FULL_FALLBACK_MEMORY_LIMIT_EXCEEDED"
			}
			return "FULL_EXACT_FALLBACK", ""
		default:
			return "FAIL", "COVERAGE_PATH_UNSUPPORTED"
		}
	default:
		return "FAIL", "COVERAGE_POLICY_UNSUPPORTED"
	}
}

func assertCoverageDefaults(t *testing.T, defaults coverageDefaults) {
	t.Helper()
	if defaults.PendingRevisionSpan != 10_000 ||
		defaults.LexicalCatchupDocuments != 10_000 ||
		defaults.LexicalCatchupBytes != 64<<20 ||
		defaults.PendingExactVectors != 50_000 ||
		defaults.FullFallbackVectors != 100_000 ||
		defaults.FallbackMemoryBytes != 128<<20 ||
		defaults.WaitTimeoutMilliseconds != 2_000 ||
		defaults.InteractiveSnapshotRetentionSeconds != 120 ||
		defaults.InteractiveSnapshotRetentionMax != 600 ||
		defaults.HistoricalReadRetentionSeconds != 900 ||
		defaults.HistoricalReadRetentionMax != 86_400 {
		t.Fatalf("coverage defaults differ from design baseline 2.0: %+v", defaults)
	}
}

func assertRevisionEvidence(t *testing.T, evidence []string) {
	t.Helper()
	expected := []string{
		"requested_revision",
		"served_revision",
		"visible_revision",
		"authorization_revision",
		"base_revision",
		"searchable_revision",
		"durable_revision",
		"statistics_revision",
	}
	if len(evidence) != len(expected) {
		t.Fatalf("revision evidence length = %d, want %d", len(evidence), len(expected))
	}
	for index := range expected {
		if evidence[index] != expected[index] {
			t.Fatalf("revision evidence[%d] = %q, want %q", index, evidence[index], expected[index])
		}
	}
}

func loadCoverageFixture(t *testing.T) coverageFixture {
	t.Helper()
	path := filepath.Join("testdata", "coverage_contract_v1.json")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var fixture coverageFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return fixture
}
