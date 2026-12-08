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

func TestPhase6H6ParameterSelectionBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h6-parameter-selection-development-arm64.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		SchemaVersion       int               `json:"schema_version"`
		Phase               string            `json:"phase"`
		QualificationStatus string            `json:"qualification_status"`
		SourceRevisions     map[string]string `json:"source_revisions"`
		SourceTreesClean    bool              `json:"source_trees_clean"`
		MatrixContract      struct {
			Population                          int   `json:"population"`
			Dimensions                          int   `json:"dimensions"`
			Queries                             int   `json:"queries"`
			MaximumConnectionsCandidates        []int `json:"maximum_connections_candidates"`
			MaximumBaseConnectionMultipliers    []int `json:"maximum_base_connection_multipliers"`
			ConstructionEffortCandidates        []int `json:"construction_effort_candidates"`
			SearchEffortCandidates              []int `json:"search_effort_candidates"`
			SegmentEntryCandidates              []int `json:"segment_entry_candidates"`
			DominatedConfigurationsStoppedEarly bool  `json:"dominated_configurations_stopped_early"`
		} `json:"matrix_contract"`
		SelectedPhysical struct {
			MaximumConnections     int    `json:"maximum_connections"`
			MaximumBaseConnections int    `json:"maximum_base_connections"`
			ConstructionEffort     int    `json:"construction_effort"`
			SegmentEntries         int    `json:"segment_entries"`
			SelectionMode          string `json:"neighbor_selection_mode"`
			CandidateExtension     bool   `json:"candidate_extension"`
			NavigationMode         string `json:"navigation_mode"`
			CandidateBudget        uint64 `json:"candidate_budget"`
		} `json:"selected_physical_configuration"`
		Runtime struct {
			ProductionDefault               bool   `json:"production_default_enabled"`
			MinimumSearchEffort             int    `json:"minimum_search_effort"`
			MinimumInnerProductSearchEffort int    `json:"minimum_inner_product_search_effort"`
			MaximumSearchEffort             int    `json:"maximum_search_effort"`
			ExactFilteredThreshold          uint64 `json:"exact_filtered_candidate_threshold"`
			MinimumCandidateBudget          uint64 `json:"minimum_candidate_budget"`
			CurrentSecurityChecked          bool   `json:"exact_filtered_enumeration_current_security_checked"`
			ReportsAchievedExact            bool   `json:"exact_filtered_enumeration_reports_achieved_exact"`
		} `json:"selected_runtime_policy_candidate"`
		Results []struct {
			DatasetID string             `json:"dataset_id"`
			Recall    map[string]float64 `json:"recall_at_10_by_selectivity"`
			P95       int64              `json:"p95_nanoseconds"`
			Truncated int                `json:"truncated_searches"`
			Qualified bool               `json:"qualified"`
		} `json:"selected_dataset_results"`
		Alternatives []struct {
			Candidate string `json:"candidate"`
			Result    string `json:"result"`
			Reason    string `json:"reason"`
		} `json:"alternative_disposition"`
		LabEvidence struct {
			ScenarioID       string `json:"scenario_id"`
			ScenarioStatus   string `json:"scenario_status"`
			MycelRevision    string `json:"mycel_revision"`
			LabRevision      string `json:"mycel_lab_revision"`
			SourceTreesClean bool   `json:"source_trees_clean"`
			ReportSHA256     string `json:"report_sha256"`
			ContractSHA256   string `json:"contract_sha256"`
			RedactionPassed  bool   `json:"redaction_passed"`
			CompletedChecks  int    `json:"completed_checks"`
		} `json:"lab_evidence"`
		Decision struct {
			SelectionComplete         bool `json:"tranche_6h6_100k_selection_complete"`
			CandidateOptInOnly        bool `json:"selected_candidate_is_opt_in_only"`
			ProductionDefaultsEnabled bool `json:"production_adaptive_defaults_enabled"`
			Phase6ExitUnblocked       bool `json:"phase_6_exit_unblocked"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.6" || evidence.QualificationStatus != "passed_tuning_selection_release_scale_pending" || !evidence.SourceTreesClean {
		t.Fatalf("invalid Phase 6H.6 evidence identity: %+v", evidence)
	}
	for name, revision := range evidence.SourceRevisions {
		if name == "" || !objectID.MatchString(revision) {
			t.Fatalf("invalid Phase 6H.6 revision %q=%q", name, revision)
		}
	}
	matrix := evidence.MatrixContract
	if matrix.Population != 100000 || matrix.Dimensions != 768 || matrix.Queries != 100 || len(matrix.MaximumConnectionsCandidates) != 3 || len(matrix.MaximumBaseConnectionMultipliers) != 2 || len(matrix.ConstructionEffortCandidates) != 3 || len(matrix.SearchEffortCandidates) != 6 || len(matrix.SegmentEntryCandidates) != 3 || !matrix.DominatedConfigurationsStoppedEarly {
		t.Fatalf("invalid Phase 6H.6 matrix contract: %+v", matrix)
	}
	physical, runtimePolicy := evidence.SelectedPhysical, evidence.Runtime
	if physical.MaximumConnections != 16 || physical.MaximumBaseConnections != 32 || physical.ConstructionEffort != 200 || physical.SegmentEntries != 25000 || physical.SelectionMode != "DIVERSIFIED" || physical.CandidateExtension || physical.NavigationMode != "DIRECT_METRIC" || physical.CandidateBudget != 500000 {
		t.Fatalf("invalid selected physical configuration: %+v", physical)
	}
	if runtimePolicy.ProductionDefault || runtimePolicy.MinimumSearchEffort != 200 || runtimePolicy.MinimumInnerProductSearchEffort != 1600 || runtimePolicy.MaximumSearchEffort != 4096 || runtimePolicy.ExactFilteredThreshold != 2048 || runtimePolicy.MinimumCandidateBudget != 500000 || !runtimePolicy.CurrentSecurityChecked || !runtimePolicy.ReportsAchievedExact {
		t.Fatalf("invalid selected runtime policy: %+v", runtimePolicy)
	}
	if len(evidence.Results) != 3 || len(evidence.Alternatives) < 10 {
		t.Fatalf("incomplete Phase 6H.6 evidence: results=%d alternatives=%d", len(evidence.Results), len(evidence.Alternatives))
	}
	for _, result := range evidence.Results {
		if result.DatasetID == "" || !result.Qualified || result.P95 >= 50000000 || result.Truncated != 0 || len(result.Recall) != 4 {
			t.Fatalf("invalid selected dataset result: %+v", result)
		}
		for selectivity, recall := range result.Recall {
			if selectivity == "" || recall < 0.95 {
				t.Fatalf("dataset %s selectivity %s recall=%v", result.DatasetID, selectivity, recall)
			}
		}
	}
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	lab := evidence.LabEvidence
	if lab.ScenarioID != "SR-ANN-MATRIX-001" || lab.ScenarioStatus != "passed" || !objectID.MatchString(lab.MycelRevision) || !objectID.MatchString(lab.LabRevision) || !lab.SourceTreesClean || !digest.MatchString(lab.ReportSHA256) || !digest.MatchString(lab.ContractSHA256) || !lab.RedactionPassed || lab.CompletedChecks != 10 {
		t.Fatalf("invalid Phase 6H.6 Lab evidence: %+v", lab)
	}
	if !evidence.Decision.SelectionComplete || !evidence.Decision.CandidateOptInOnly || evidence.Decision.ProductionDefaultsEnabled || evidence.Decision.Phase6ExitUnblocked {
		t.Fatalf("invalid Phase 6H.6 decision: %+v", evidence.Decision)
	}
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
