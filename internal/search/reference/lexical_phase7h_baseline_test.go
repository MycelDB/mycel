package reference_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

func TestPhase7HNativeLexicalDevelopmentBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase7h-native-lexical-development-arm64.json")
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		SchemaVersion              int               `json:"schema_version"`
		Phase                      string            `json:"phase"`
		Classification             string            `json:"classification"`
		QualificationStatus        string            `json:"qualification_status"`
		ProductionPerformanceClaim bool              `json:"production_performance_claim"`
		SourceRevisions            map[string]string `json:"source_revisions"`
		SourceTreesClean           bool              `json:"source_trees_clean"`
		Environment                struct {
			GOOS               string `json:"goos"`
			GOARCH             string `json:"goarch"`
			CPU                string `json:"cpu"`
			NativeArchitecture bool   `json:"native_architecture"`
		} `json:"environment"`
		BenchmarkProtocol struct {
			Documents         int    `json:"documents"`
			ManySmallSegments int    `json:"many_small_segment_count"`
			Samples           int    `json:"samples"`
			LogSHA256         string `json:"benchmark_log_sha256"`
		} `json:"benchmark_protocol"`
		Benchmarks []struct {
			Name        string  `json:"name"`
			Median      int64   `json:"median_nanoseconds_per_operation"`
			P95         int64   `json:"p95_nanoseconds_per_operation"`
			Bytes       int64   `json:"median_bytes_per_operation"`
			Allocations int64   `json:"median_allocations_per_operation"`
			Samples     []int64 `json:"samples_nanoseconds"`
		} `json:"benchmarks"`
		Fixtures    map[string]string `json:"permanent_fixtures"`
		LabEvidence []struct {
			ScenarioID      string `json:"scenario_id"`
			Status          string `json:"status"`
			CompletedChecks int    `json:"completed_checks"`
			ReportSHA       string `json:"report_sha256"`
			RedactionSHA    string `json:"redaction_scan_sha256"`
		} `json:"lab_evidence"`
		Validation  map[string]bool `json:"validation"`
		Limitations []string        `json:"limitations"`
		Decision    struct {
			ImplementationComplete bool `json:"phase_7_implementation_complete"`
			ExitApproved           bool `json:"phase_7_exit_approval_granted"`
			Phase8Authorized       bool `json:"phase_8_serving_cutover_authorized"`
			LegacyAuthority        bool `json:"legacy_lexical_serving_authority"`
			ANNReopened            bool `json:"ann_work_reopened"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(payload, &evidence); err != nil {
		t.Fatal(err)
	}
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	revision := regexp.MustCompile(`^[0-9a-f]{40}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "7H" || evidence.Classification != "development_native_arm64_source_qualification" || evidence.QualificationStatus != "source_qualified_exit_approval_pending" || evidence.ProductionPerformanceClaim || !evidence.SourceTreesClean {
		t.Fatalf("invalid Phase 7H baseline identity: %+v", evidence)
	}
	if len(evidence.SourceRevisions) != 6 {
		t.Fatalf("source revisions = %v", evidence.SourceRevisions)
	}
	for repository, value := range evidence.SourceRevisions {
		if repository == "" || !revision.MatchString(value) {
			t.Fatalf("invalid source revision %q=%q", repository, value)
		}
	}
	if evidence.Environment.GOOS != "darwin" || evidence.Environment.GOARCH != "arm64" || evidence.Environment.CPU == "" || !evidence.Environment.NativeArchitecture || evidence.BenchmarkProtocol.Documents != 1000 || evidence.BenchmarkProtocol.ManySmallSegments != 100 || evidence.BenchmarkProtocol.Samples != 5 || !digest.MatchString(evidence.BenchmarkProtocol.LogSHA256) {
		t.Fatalf("invalid Phase 7H environment/protocol: %+v %+v", evidence.Environment, evidence.BenchmarkProtocol)
	}
	expectedBenchmarks := map[string]int64{"BenchmarkBuildTargetSegment1000": 5984275, "BenchmarkOpenTargetSegment1000": 3916575, "BenchmarkExactBM25_1000Documents": 53187667, "BenchmarkExactBM25_1000Documents100Segments": 55814658}
	if len(evidence.Benchmarks) != len(expectedBenchmarks) {
		t.Fatalf("benchmark count = %d", len(evidence.Benchmarks))
	}
	for _, benchmark := range evidence.Benchmarks {
		if benchmark.Median != expectedBenchmarks[benchmark.Name] || benchmark.P95 < benchmark.Median || benchmark.Bytes <= 0 || benchmark.Allocations <= 0 || len(benchmark.Samples) != 5 {
			t.Fatalf("invalid benchmark evidence: %+v", benchmark)
		}
	}
	if len(evidence.Fixtures) != 2 {
		t.Fatalf("fixture evidence = %v", evidence.Fixtures)
	}
	for name, value := range evidence.Fixtures {
		if name == "" || !digest.MatchString(value) {
			t.Fatalf("invalid fixture digest %q=%q", name, value)
		}
	}
	expectedChecks := map[string]int{"SR-LEXICAL-EXACT-RANKING-001": 7, "SR-LEXICAL-GENERATION-RECOVERY-001": 7, "SR-LEXICAL-SHADOW-QUALIFICATION-001": 11, "SR-LEXICAL-TARGET-SEGMENT-001": 7}
	if len(evidence.LabEvidence) != len(expectedChecks) {
		t.Fatalf("Lab evidence count = %d", len(evidence.LabEvidence))
	}
	for _, scenario := range evidence.LabEvidence {
		if scenario.Status != "passed" || scenario.CompletedChecks != expectedChecks[scenario.ScenarioID] || !digest.MatchString(scenario.ReportSHA) || !digest.MatchString(scenario.RedactionSHA) {
			t.Fatalf("invalid Lab scenario evidence: %+v", scenario)
		}
	}
	for _, required := range []string{"serial_make_test_passed", "race_passed", "go_vet_passed", "docs_check_passed", "codec_fuzz_passed", "target_fuzz_passed", "linux_386_compile_passed", "linux_arm64_compile_passed", "windows_amd64_compile_passed", "clean_source_lab_reports_passed", "redaction_passed"} {
		if !evidence.Validation[required] {
			t.Fatalf("required validation %q is not pinned", required)
		}
	}
	if len(evidence.Limitations) < 4 || !evidence.Decision.ImplementationComplete || evidence.Decision.ExitApproved || evidence.Decision.Phase8Authorized || !evidence.Decision.LegacyAuthority || evidence.Decision.ANNReopened {
		t.Fatalf("invalid Phase 7H decision/limitations: %+v %v", evidence.Decision, evidence.Limitations)
	}
}
