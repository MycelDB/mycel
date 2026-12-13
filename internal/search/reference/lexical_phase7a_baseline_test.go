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

func TestPhase7ALegacyLexicalDevelopmentBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase7a-legacy-lexical-development-arm64.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		SchemaVersion       int    `json:"schema_version"`
		Phase               string `json:"phase"`
		Classification      string `json:"classification"`
		QualificationStatus string `json:"qualification_status"`
		Source              struct {
			Revision string `json:"revision"`
			Tree     string `json:"tree"`
			Dirty    bool   `json:"dirty"`
		} `json:"source"`
		Environment struct {
			GOOS        string `json:"goos"`
			GOARCH      string `json:"goarch"`
			LogicalCPUs int    `json:"logical_cpus"`
			Memory      uint64 `json:"total_memory_bytes"`
		} `json:"environment"`
		Benchmark struct {
			Name       string `json:"name"`
			Command    string `json:"command"`
			Legacy     bool   `json:"legacy_reference_path"`
			TargetUsed bool   `json:"target_format_used"`
			Population int    `json:"population"`
			Matches    int    `json:"matching_documents"`
			PageSize   int    `json:"page_size"`
			Runs       []struct {
				Iterations  int     `json:"iterations"`
				Nanoseconds int64   `json:"nanoseconds_per_operation"`
				Bytes       int64   `json:"bytes_per_operation"`
				Allocations float64 `json:"allocations_per_operation"`
			} `json:"runs"`
			Summary struct {
				MinimumNanoseconds int64   `json:"minimum_nanoseconds_per_operation"`
				MedianNanoseconds  int64   `json:"median_nanoseconds_per_operation"`
				MaximumNanoseconds int64   `json:"maximum_nanoseconds_per_operation"`
				MeanNanoseconds    int64   `json:"mean_nanoseconds_per_operation"`
				MeanBytes          int64   `json:"mean_bytes_per_operation"`
				MeanAllocations    float64 `json:"mean_allocations_per_operation"`
			} `json:"summary"`
			RawOutput       string `json:"raw_output"`
			RawOutputSHA256 string `json:"raw_output_sha256"`
		} `json:"benchmark"`
		Limitations []string `json:"limitations"`
		Decision    struct {
			BaselineSatisfied bool `json:"baseline_requirement_satisfied"`
			ProductionClaim   bool `json:"production_claim_allowed"`
			ServingChanged    bool `json:"serving_authority_changed"`
			TargetQualified   bool `json:"phase_7_target_qualified"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "7A" || evidence.Classification != "development-only-legacy-lexical-reference" || evidence.QualificationStatus != "baseline-recorded-no-production-claim" {
		t.Fatalf("invalid Phase 7A baseline identity: %+v", evidence)
	}
	if !objectID.MatchString(evidence.Source.Revision) || !objectID.MatchString(evidence.Source.Tree) || evidence.Source.Dirty {
		t.Fatalf("invalid Phase 7A source provenance: %+v", evidence.Source)
	}
	if evidence.Environment.GOOS != "darwin" || evidence.Environment.GOARCH != "arm64" || evidence.Environment.LogicalCPUs != 16 || evidence.Environment.Memory != 64<<30 {
		t.Fatalf("invalid Phase 7A environment: %+v", evidence.Environment)
	}
	benchmark := evidence.Benchmark
	if benchmark.Name != "BenchmarkSearchBroadTerm10000FirstPage" || benchmark.Command == "" || !benchmark.Legacy || benchmark.TargetUsed || benchmark.Population != 10000 || benchmark.Matches != 10000 || benchmark.PageSize != 20 || len(benchmark.Runs) != 5 {
		t.Fatalf("invalid Phase 7A benchmark contract: %+v", benchmark)
	}
	for _, run := range benchmark.Runs {
		if run.Iterations <= 0 || run.Nanoseconds <= 0 || run.Bytes <= 0 || run.Allocations <= 0 {
			t.Fatalf("invalid Phase 7A benchmark run: %+v", run)
		}
	}
	if benchmark.Summary.MinimumNanoseconds != 8254284 || benchmark.Summary.MedianNanoseconds != 8515415 || benchmark.Summary.MaximumNanoseconds != 9065029 || benchmark.Summary.MeanNanoseconds != 8651492 || benchmark.Summary.MeanBytes != 8831281 || benchmark.Summary.MeanAllocations != 80094.8 {
		t.Fatalf("invalid Phase 7A benchmark summary: %+v", benchmark.Summary)
	}
	digest := sha256.Sum256([]byte(benchmark.RawOutput))
	if hex.EncodeToString(digest[:]) != benchmark.RawOutputSHA256 {
		t.Fatalf("Phase 7A raw output digest mismatch: got %s want %s", hex.EncodeToString(digest[:]), benchmark.RawOutputSHA256)
	}
	if len(evidence.Limitations) < 4 || !evidence.Decision.BaselineSatisfied || evidence.Decision.ProductionClaim || evidence.Decision.ServingChanged || evidence.Decision.TargetQualified {
		t.Fatalf("invalid Phase 7A evidence decision: %+v limitations=%+v", evidence.Decision, evidence.Limitations)
	}
}
