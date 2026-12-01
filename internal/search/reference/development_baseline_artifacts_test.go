package reference_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

type developmentBaselineReport struct {
	SchemaVersion        int     `json:"schema_version"`
	Classification       string  `json:"classification"`
	QualificationProfile *string `json:"qualification_profile"`
	LatencyClaimsAllowed bool    `json:"latency_claims_allowed"`
	Source               struct {
		Revision string `json:"revision"`
		Tree     string `json:"tree"`
		Dirty    bool   `json:"dirty"`
	} `json:"source"`
	Results []struct {
		Name            string `json:"name"`
		RawOutput       string `json:"raw_output"`
		RawOutputSHA256 string `json:"raw_output_sha256"`
	} `json:"results"`
	NotRun      []string `json:"not_run"`
	Limitations []string `json:"limitations"`
}

func TestPhase0DevelopmentBaselineArtifacts(t *testing.T) {
	root := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines")
	reportPath := filepath.Join(root, "phase0-development-arm64.json")
	data, err := os.ReadFile(reportPath)
	if err != nil {
		t.Fatalf("read development baseline: %v", err)
	}
	var report developmentBaselineReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatalf("decode development baseline: %v", err)
	}
	if report.SchemaVersion != 1 || report.Classification != "development-baseline-only" {
		t.Fatalf("unexpected development baseline identity: %+v", report)
	}
	if report.QualificationProfile != nil || report.LatencyClaimsAllowed || report.Source.Dirty {
		t.Fatal("development baseline must not claim qualification or use a dirty source")
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	if !objectID.MatchString(report.Source.Revision) || !objectID.MatchString(report.Source.Tree) {
		t.Fatalf("development baseline source is not pinned: %+v", report.Source)
	}
	if len(report.Results) == 0 || len(report.NotRun) == 0 || len(report.Limitations) == 0 {
		t.Fatal("development baseline must include results, exclusions and limitations")
	}
	for _, result := range report.Results {
		raw, err := os.ReadFile(filepath.Join(root, result.RawOutput))
		if err != nil {
			t.Fatalf("read raw output for %s: %v", result.Name, err)
		}
		digest := sha256.Sum256(raw)
		if got := hex.EncodeToString(digest[:]); got != result.RawOutputSHA256 {
			t.Fatalf("raw output digest for %s = %s, want %s", result.Name, got, result.RawOutputSHA256)
		}
	}
}
