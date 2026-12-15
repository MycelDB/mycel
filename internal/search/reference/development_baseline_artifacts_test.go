package reference_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"testing"
	"time"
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

func TestPhase6H7SegmentedRecoveryBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h7-segmented-recovery-validation.json")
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
		Scenario            struct {
			ID                string `json:"id"`
			Status            string `json:"status"`
			NonDestructive    bool   `json:"non_destructive"`
			CompletedChecks   int    `json:"completed_checks"`
			ReportSHA256      string `json:"report_sha256"`
			ContractSHA256    string `json:"contract_sha256"`
			RecoveryLogSHA256 string `json:"recovery_log_sha256"`
			RaceLogSHA256     string `json:"race_log_sha256"`
			RedactionPassed   bool   `json:"redaction_passed"`
		} `json:"scenario"`
		Qualified struct {
			Restart struct {
				AllSegmentsReopened   bool `json:"all_manifest_segments_reopened"`
				AllSegmentsSearchable bool `json:"all_segments_searchable"`
				PartialServingAllowed bool `json:"partial_segment_serving_allowed"`
			} `json:"segmented_restart"`
			Corruption struct {
				MissingFencesAggregate bool `json:"missing_segment_fences_whole_aggregate"`
				CorruptFencesAggregate bool `json:"corrupt_segment_fences_whole_aggregate"`
				PredecessorPreserved   bool `json:"corrupt_replacement_preserves_segmented_predecessor"`
				CancelledArtifacts     int  `json:"cancelled_segment_build_private_artifacts_remaining"`
			} `json:"corruption_and_incomplete_builds"`
			Promotion struct {
				LostGenerationRebuilt bool `json:"lost_local_segmented_generation_rebuilt"`
				NewFence              bool `json:"new_leadership_fence_applied"`
			} `json:"promotion"`
			Security struct {
				AuthorizationRechecked bool `json:"authorization_rechecked_immediately_before_authoritative_ann_scoring"`
				RevisionRechecked      bool `json:"security_revision_rechecked_immediately_before_authoritative_ann_scoring"`
				VisibilityRechecked    bool `json:"current_entity_visibility_rechecked_immediately_before_authoritative_ann_scoring"`
				RevocationReads        int  `json:"traversal_time_revocation_authoritative_vectors_read"`
				ErasureReads           int  `json:"traversal_time_erasure_authoritative_vectors_read"`
				Published              int  `json:"revoked_or_erased_results_published"`
			} `json:"security"`
			Resources struct {
				RacePassed   bool `json:"race_detector_passed"`
				OutsideApply bool `json:"physical_work_outside_authoritative_apply"`
			} `json:"resource_and_concurrency"`
		} `json:"qualified_behavior"`
		Decision struct {
			SourceComplete      bool `json:"tranche_6h7_non_destructive_source_qualification_complete"`
			OperationalComplete bool `json:"operational_qualification_complete"`
			ProductionDefaults  bool `json:"production_adaptive_defaults_enabled"`
			Phase6ExitUnblocked bool `json:"phase_6_exit_unblocked"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.7" || evidence.QualificationStatus != "source_qualified_operational_qualification_pending" || !evidence.SourceTreesClean {
		t.Fatalf("invalid Phase 6H.7 evidence identity: %+v", evidence)
	}
	for name, revision := range evidence.SourceRevisions {
		if name == "" || !objectID.MatchString(revision) {
			t.Fatalf("invalid Phase 6H.7 revision %q=%q", name, revision)
		}
	}
	scenario := evidence.Scenario
	if scenario.ID != "SR-ANN-RECOVERY-001" || scenario.Status != "passed" || !scenario.NonDestructive || scenario.CompletedChecks != 14 || !digest.MatchString(scenario.ReportSHA256) || !digest.MatchString(scenario.ContractSHA256) || !digest.MatchString(scenario.RecoveryLogSHA256) || !digest.MatchString(scenario.RaceLogSHA256) || !scenario.RedactionPassed {
		t.Fatalf("invalid Phase 6H.7 scenario evidence: %+v", scenario)
	}
	qualified := evidence.Qualified
	if !qualified.Restart.AllSegmentsReopened || !qualified.Restart.AllSegmentsSearchable || qualified.Restart.PartialServingAllowed || !qualified.Corruption.MissingFencesAggregate || !qualified.Corruption.CorruptFencesAggregate || !qualified.Corruption.PredecessorPreserved || qualified.Corruption.CancelledArtifacts != 0 || !qualified.Promotion.LostGenerationRebuilt || !qualified.Promotion.NewFence {
		t.Fatalf("invalid Phase 6H.7 recovery behavior: %+v", qualified)
	}
	if !qualified.Security.AuthorizationRechecked || !qualified.Security.RevisionRechecked || !qualified.Security.VisibilityRechecked || qualified.Security.RevocationReads != 0 || qualified.Security.ErasureReads != 0 || qualified.Security.Published != 0 || !qualified.Resources.RacePassed || !qualified.Resources.OutsideApply {
		t.Fatalf("invalid Phase 6H.7 security/race behavior: %+v", qualified)
	}
	decision := evidence.Decision
	if !decision.SourceComplete || decision.OperationalComplete || decision.ProductionDefaults || decision.Phase6ExitUnblocked {
		t.Fatalf("invalid Phase 6H.7 decision: %+v", decision)
	}
}

func TestPhase6H8MillionVectorARM64ReleaseBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h8-million-vector-release-arm64.json")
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
		Environment         struct {
			Provider                  string  `json:"provider"`
			InstanceType              string  `json:"instance_type"`
			GOOS                      string  `json:"goos"`
			GOARCH                    string  `json:"goarch"`
			LogicalCPUs               int     `json:"logical_cpus"`
			TotalMemoryBytes          uint64  `json:"total_memory_bytes"`
			PreflightLoadPerCPU       float64 `json:"preflight_load_per_cpu"`
			IsolatedHostAcknowledged  bool    `json:"isolated_host_acknowledged"`
			EphemeralResourcesDeleted bool    `json:"ephemeral_resources_deleted"`
		} `json:"environment"`
		Dataset struct {
			ID         string `json:"id"`
			Population int    `json:"population"`
			Dimensions int    `json:"dimensions"`
			Metric     string `json:"metric"`
			Queries    int    `json:"queries"`
			ExactTopK  int    `json:"exact_top_k"`
			DatasetSHA string `json:"dataset_sha256"`
			GroundSHA  string `json:"ground_truth_sha256"`
		} `json:"dataset"`
		Configuration struct {
			MaximumConnections     int    `json:"maximum_connections"`
			MaximumBaseConnections int    `json:"maximum_base_connections"`
			ConstructionEffort     int    `json:"construction_effort"`
			SegmentEntries         int    `json:"segment_entries"`
			SegmentCount           int    `json:"segment_count"`
			SelectionMode          string `json:"neighbor_selection_mode"`
			CandidateExtension     bool   `json:"candidate_extension"`
			NavigationMode         string `json:"navigation_mode"`
			CandidateBudget        uint64 `json:"candidate_budget"`
			ExactThreshold         int    `json:"exact_filtered_candidate_threshold"`
			SearchEffort           int    `json:"search_effort"`
		} `json:"configuration"`
		Cold struct {
			Recall    map[string]float64 `json:"recall_at_10_by_selectivity"`
			P95       int64              `json:"p95_nanoseconds"`
			Examined  uint64             `json:"candidates_examined"`
			Truncated int                `json:"truncated_searches"`
			Searches  int                `json:"searches"`
		} `json:"cold_results"`
		Gates struct {
			MinimumRecall float64 `json:"minimum_recall_at_10"`
			MaximumP95    int64   `json:"maximum_concurrency_1_p95_nanoseconds"`
			RecallPassed  bool    `json:"recall_passed"`
			LatencyPassed bool    `json:"latency_passed"`
			TruncatePass  bool    `json:"truncation_passed"`
			Qualified     bool    `json:"qualified"`
		} `json:"gates"`
		Diagnosis struct {
			BudgetPerSegment       uint64 `json:"candidate_budget_per_segment"`
			AllANNTruncated        bool   `json:"all_non_exact_cold_searches_truncated"`
			FullEffortPerSegment   bool   `json:"fanout_applied_search_effort_independently_to_every_segment"`
			CandidateCeilingRaised bool   `json:"hard_candidate_ceiling_raised"`
			MemoryCeilingRaised    bool   `json:"hard_memory_ceiling_raised"`
		} `json:"diagnosis"`
		Evidence struct {
			LogSHA          string `json:"qualification_log_sha256"`
			ManifestSHA     string `json:"manifest_sha256"`
			RedactionPassed bool   `json:"redaction_passed"`
		} `json:"evidence"`
		Decision struct {
			FinalistDisproved   bool     `json:"phase6h6_finalist_disproved_at_release_scale"`
			ProductionDefaults  bool     `json:"production_adaptive_defaults_enabled"`
			Phase6ExitUnblocked bool     `json:"phase_6_exit_unblocked"`
			CandidatePreserved  bool     `json:"candidate_budget_ceiling_preserved"`
			MemoryPreserved     bool     `json:"memory_ceiling_preserved"`
			FollowUp            []string `json:"required_follow_up"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.8" || evidence.QualificationStatus != "failed_release_scale_candidate_budget_recall_latency" || !evidence.SourceTreesClean {
		t.Fatalf("invalid Phase 6H.8 evidence identity: %+v", evidence)
	}
	for name, revision := range evidence.SourceRevisions {
		if name == "" || !objectID.MatchString(revision) {
			t.Fatalf("invalid Phase 6H.8 revision %q=%q", name, revision)
		}
	}
	environment := evidence.Environment
	if environment.Provider != "AWS EC2" || environment.InstanceType != "m7g.4xlarge" || environment.GOOS != "linux" || environment.GOARCH != "arm64" || environment.LogicalCPUs != 16 || environment.TotalMemoryBytes < 32<<30 || environment.PreflightLoadPerCPU > 0.25 || !environment.IsolatedHostAcknowledged || !environment.EphemeralResourcesDeleted {
		t.Fatalf("invalid Phase 6H.8 environment: %+v", environment)
	}
	dataset := evidence.Dataset
	if dataset.ID != "ann-stress-random-ip-1m-768-v1" || dataset.Population != 1000000 || dataset.Dimensions != 768 || dataset.Metric != "INNER_PRODUCT" || dataset.Queries != 100 || dataset.ExactTopK != 100 || !digest.MatchString(dataset.DatasetSHA) || !digest.MatchString(dataset.GroundSHA) {
		t.Fatalf("invalid Phase 6H.8 dataset: %+v", dataset)
	}
	configuration := evidence.Configuration
	if configuration.MaximumConnections != 16 || configuration.MaximumBaseConnections != 32 || configuration.ConstructionEffort != 200 || configuration.SegmentEntries != 25000 || configuration.SegmentCount != 40 || configuration.SelectionMode != "DIVERSIFIED" || configuration.CandidateExtension || configuration.NavigationMode != "DIRECT_METRIC" || configuration.CandidateBudget != 500000 || configuration.ExactThreshold != 2048 || configuration.SearchEffort != 1600 {
		t.Fatalf("invalid Phase 6H.8 configuration: %+v", configuration)
	}
	if len(evidence.Cold.Recall) != 4 || evidence.Cold.Recall["10000"] != 0.839 || evidence.Cold.Recall["1000"] != 0.816 || evidence.Cold.Recall["100"] != 0.748 || evidence.Cold.Recall["10"] != 1 || evidence.Cold.P95 != 136665399 || evidence.Cold.Examined != 150098300 || evidence.Cold.Truncated != 300 || evidence.Cold.Searches != 400 {
		t.Fatalf("invalid Phase 6H.8 cold result: %+v", evidence.Cold)
	}
	if evidence.Gates.MinimumRecall != 0.95 || evidence.Gates.MaximumP95 != 50000000 || evidence.Gates.RecallPassed || evidence.Gates.LatencyPassed || evidence.Gates.TruncatePass || evidence.Gates.Qualified {
		t.Fatalf("invalid Phase 6H.8 gate result: %+v", evidence.Gates)
	}
	if evidence.Diagnosis.BudgetPerSegment != 12500 || !evidence.Diagnosis.AllANNTruncated || !evidence.Diagnosis.FullEffortPerSegment || evidence.Diagnosis.CandidateCeilingRaised || evidence.Diagnosis.MemoryCeilingRaised {
		t.Fatalf("invalid Phase 6H.8 diagnosis: %+v", evidence.Diagnosis)
	}
	if !digest.MatchString(evidence.Evidence.LogSHA) || !digest.MatchString(evidence.Evidence.ManifestSHA) || !evidence.Evidence.RedactionPassed {
		t.Fatalf("invalid Phase 6H.8 raw evidence: %+v", evidence.Evidence)
	}
	decision := evidence.Decision
	if !decision.FinalistDisproved || decision.ProductionDefaults || decision.Phase6ExitUnblocked || !decision.CandidatePreserved || !decision.MemoryPreserved || len(decision.FollowUp) < 5 {
		t.Fatalf("invalid Phase 6H.8 decision: %+v", decision)
	}
}

func TestPhase6H8ProgressiveFanoutDiagnosticBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h8-progressive-fanout-diagnostic-arm64.json")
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
		Environment         struct {
			Provider                  string  `json:"provider"`
			InstanceType              string  `json:"instance_type"`
			GOOS                      string  `json:"goos"`
			GOARCH                    string  `json:"goarch"`
			LogicalCPUs               int     `json:"logical_cpus"`
			CostLessThan              float64 `json:"estimated_total_cost_usd_less_than"`
			EphemeralResourcesDeleted bool    `json:"ephemeral_resources_deleted"`
		} `json:"environment"`
		Dataset struct {
			ID         string `json:"id"`
			Population int    `json:"population"`
			Dimensions int    `json:"dimensions"`
			Metric     string `json:"metric"`
			Queries    int    `json:"queries"`
		} `json:"dataset"`
		Physical struct {
			SegmentEntries           int    `json:"segment_entries"`
			SegmentCount             int    `json:"segment_count"`
			CandidateBudget          uint64 `json:"candidate_budget"`
			VectorSectionBytes       uint64 `json:"vector_section_bytes"`
			MaximumMappedSearchBytes uint64 `json:"maximum_mapped_search_bytes"`
		} `json:"physical_configuration"`
		Strategies []struct {
			ID               string             `json:"id"`
			ProbeEffort      int                `json:"probe_effort"`
			DeepEffort       int                `json:"deep_effort"`
			DeepenedSegments int                `json:"maximum_deepened_segments"`
			ExactThreshold   int                `json:"exact_filtered_threshold"`
			Recall           map[string]float64 `json:"recall_at_10"`
			P95              int64              `json:"p95_nanoseconds"`
			Examined         uint64             `json:"candidates_examined"`
			Truncated        int                `json:"truncated_searches"`
			Qualified        bool               `json:"qualified"`
		} `json:"strategies"`
		Gates struct {
			MinimumRecall float64 `json:"minimum_recall_at_10"`
			MaximumP95    int64   `json:"maximum_p95_nanoseconds"`
			RecallPassed  bool    `json:"any_strategy_recall_passed"`
			LatencyPassed bool    `json:"any_strategy_latency_passed"`
			NoTruncation  bool    `json:"all_strategies_no_truncation"`
			AnyQualified  bool    `json:"any_strategy_qualified"`
		} `json:"gates"`
		Diagnosis struct {
			TruncationEliminated bool     `json:"progressive_fanout_eliminated_budget_truncation"`
			RecallPreserved      bool     `json:"progressive_fanout_preserved_release_recall"`
			BestRecallStrategies []string `json:"best_recall_strategy_ids"`
			BestRecall           float64  `json:"best_unfiltered_recall_at_10"`
			BestLatencyStrategy  string   `json:"best_latency_strategy"`
			BestP95              int64    `json:"best_p95_nanoseconds"`
			ExactThresholdMissed bool     `json:"one_percent_population_exceeded_10000_exact_threshold"`
			RoutingRejected      bool     `json:"independent_segment_score_routing_rejected"`
		} `json:"diagnosis"`
		Evidence struct {
			LogSHA          string `json:"qualification_log_sha256"`
			ManifestSHA     string `json:"manifest_sha256"`
			RedactionPassed bool   `json:"redaction_passed"`
			OutputBounded   bool   `json:"output_bounded"`
		} `json:"evidence"`
		Decision struct {
			ProgressiveSelected bool     `json:"progressive_segment_search_selected"`
			FullReleaseAllowed  bool     `json:"full_repeated_release_test_authorized"`
			ProductionDefaults  bool     `json:"production_adaptive_defaults_enabled"`
			Phase6ExitUnblocked bool     `json:"phase_6_exit_unblocked"`
			CandidatePreserved  bool     `json:"candidate_budget_ceiling_preserved"`
			MemoryPreserved     bool     `json:"memory_ceiling_preserved"`
			FollowUp            []string `json:"required_follow_up"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.8" || evidence.QualificationStatus != "failed_no_progressive_strategy_qualified" || !evidence.SourceTreesClean {
		t.Fatalf("invalid progressive diagnostic identity: %+v", evidence)
	}
	for name, revision := range evidence.SourceRevisions {
		if name == "" || !objectID.MatchString(revision) {
			t.Fatalf("invalid progressive diagnostic revision %q=%q", name, revision)
		}
	}
	if evidence.Environment.Provider != "AWS EC2" || evidence.Environment.InstanceType != "m7g.4xlarge" || evidence.Environment.GOOS != "linux" || evidence.Environment.GOARCH != "arm64" || evidence.Environment.LogicalCPUs != 16 || evidence.Environment.CostLessThan > 10 || !evidence.Environment.EphemeralResourcesDeleted {
		t.Fatalf("invalid progressive diagnostic environment: %+v", evidence.Environment)
	}
	if evidence.Dataset.ID != "ann-stress-random-ip-1m-768-v1" || evidence.Dataset.Population != 1000000 || evidence.Dataset.Dimensions != 768 || evidence.Dataset.Metric != "INNER_PRODUCT" || evidence.Dataset.Queries != 100 {
		t.Fatalf("invalid progressive diagnostic dataset: %+v", evidence.Dataset)
	}
	if evidence.Physical.SegmentEntries != 25000 || evidence.Physical.SegmentCount != 40 || evidence.Physical.CandidateBudget != 500000 || evidence.Physical.VectorSectionBytes != 3072000000 || evidence.Physical.MaximumMappedSearchBytes != 512<<20 {
		t.Fatalf("invalid progressive diagnostic physical contract: %+v", evidence.Physical)
	}
	if len(evidence.Strategies) != 7 {
		t.Fatalf("progressive diagnostic strategies = %d, want 7", len(evidence.Strategies))
	}
	bestRecall, bestP95 := 0.0, int64(^uint64(0)>>1)
	seen := map[string]struct{}{}
	for _, strategy := range evidence.Strategies {
		if strategy.ID == "" || strategy.ProbeEffort <= 0 || strategy.DeepEffort != 1600 || strategy.DeepenedSegments != 8 && strategy.DeepenedSegments != 12 || strategy.ExactThreshold != 2048 && strategy.ExactThreshold != 10000 || len(strategy.Recall) != 4 || strategy.Examined == 0 || strategy.Truncated != 0 || strategy.Qualified {
			t.Fatalf("invalid progressive strategy: %+v", strategy)
		}
		if _, duplicate := seen[strategy.ID]; duplicate {
			t.Fatalf("duplicate progressive strategy %q", strategy.ID)
		}
		seen[strategy.ID] = struct{}{}
		if strategy.Recall["10000"] > bestRecall {
			bestRecall = strategy.Recall["10000"]
		}
		if strategy.P95 < bestP95 {
			bestP95 = strategy.P95
		}
	}
	if evidence.Gates.MinimumRecall != 0.95 || evidence.Gates.MaximumP95 != 50000000 || evidence.Gates.RecallPassed || evidence.Gates.LatencyPassed || !evidence.Gates.NoTruncation || evidence.Gates.AnyQualified {
		t.Fatalf("invalid progressive diagnostic gates: %+v", evidence.Gates)
	}
	if !evidence.Diagnosis.TruncationEliminated || evidence.Diagnosis.RecallPreserved || len(evidence.Diagnosis.BestRecallStrategies) != 2 || evidence.Diagnosis.BestRecallStrategies[0] != "progressive-p200-d12-xf2048" || evidence.Diagnosis.BestRecallStrategies[1] != "progressive-p200-d12-xf10000" || evidence.Diagnosis.BestRecall != bestRecall || evidence.Diagnosis.BestLatencyStrategy != "progressive-p64-d8-xf10000" || evidence.Diagnosis.BestP95 != bestP95 || !evidence.Diagnosis.ExactThresholdMissed || !evidence.Diagnosis.RoutingRejected {
		t.Fatalf("invalid progressive diagnostic diagnosis: %+v bestRecall=%v bestP95=%d", evidence.Diagnosis, bestRecall, bestP95)
	}
	if !digest.MatchString(evidence.Evidence.LogSHA) || !digest.MatchString(evidence.Evidence.ManifestSHA) || !evidence.Evidence.RedactionPassed || !evidence.Evidence.OutputBounded {
		t.Fatalf("invalid progressive diagnostic evidence: %+v", evidence.Evidence)
	}
	decision := evidence.Decision
	if decision.ProgressiveSelected || decision.FullReleaseAllowed || decision.ProductionDefaults || decision.Phase6ExitUnblocked || !decision.CandidatePreserved || !decision.MemoryPreserved || len(decision.FollowUp) < 5 {
		t.Fatalf("invalid progressive diagnostic decision: %+v", decision)
	}
}

func TestPhase6H8AGlobalNavigationFeasibilityFixturesBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h8a-global-navigation-feasibility-fixtures.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		SchemaVersion       int               `json:"schema_version"`
		Phase               string            `json:"phase"`
		Classification      string            `json:"classification"`
		QualificationStatus string            `json:"qualification_status"`
		SourceRevisions     map[string]string `json:"source_revisions"`
		SourceTreesClean    bool              `json:"source_trees_clean"`
		ServingChanged      bool              `json:"serving_behavior_changed"`
		FormatChanged       bool              `json:"physical_format_changed"`
		ProductionChanged   bool              `json:"production_policy_changed"`
		Projection          struct {
			Domain               string `json:"domain"`
			Algorithm            string `json:"algorithm"`
			Accumulation         string `json:"canonical_accumulation"`
			Rounding             string `json:"output_rounding"`
			ConfigurationDerived bool   `json:"configuration_derived"`
			GoldenSHA            string `json:"cross_architecture_golden_sha256"`
		} `json:"projection_fixture"`
		SignedInt8 struct {
			Minimum        int    `json:"symmetric_minimum"`
			Maximum        int    `json:"symmetric_maximum"`
			ScaleFormat    string `json:"scale_format"`
			Rounding       string `json:"rounding"`
			Accumulation   string `json:"dot_accumulation"`
			ScoreAuthority bool   `json:"score_authority"`
		} `json:"signed_int8_fixture"`
		Oracles struct {
			RangeHistogram    bool `json:"parameter_matrix_exact_top10_range_histogram"`
			ProgressiveItems  bool `json:"progressive_deepened_exact_top10_item_coverage"`
			ProgressiveRanges bool `json:"progressive_deepened_exact_range_coverage"`
			BoundedOutput     bool `json:"bounded_aggregate_output"`
			ServingMetadata   bool `json:"serving_routing_metadata"`
		} `json:"segment_coverage_oracles"`
		Invariants struct {
			Float32Authority bool `json:"authoritative_float32_unchanged"`
			ExactNavigation  bool `json:"exact_uses_graph_navigation"`
			ProjectedPublic  bool `json:"projected_scores_public"`
			CandidateRaised  bool `json:"candidate_ceiling_raised"`
			MemoryRaised     bool `json:"memory_ceiling_raised"`
			DefaultsEnabled  bool `json:"adaptive_defaults_enabled"`
		} `json:"invariants"`
		Validation struct {
			SerialTests     bool     `json:"serial_make_test_passed"`
			Race            bool     `json:"focused_race_passed"`
			Docs            bool     `json:"docs_check_passed"`
			Scenario        string   `json:"lab_scenario"`
			ScenarioStatus  string   `json:"lab_scenario_status"`
			ReportSHA       string   `json:"lab_report_sha256"`
			ContractSHA     string   `json:"lab_contract_sha256"`
			RedactionPassed bool     `json:"redaction_passed"`
			OutputBounded   bool     `json:"output_bounded"`
			CompletedChecks []string `json:"completed_checks"`
		} `json:"validation"`
		Decision struct {
			DimensionSelected  bool   `json:"projection_dimension_selected"`
			EncodingSelected   bool   `json:"navigation_encoding_selected"`
			BuilderImplemented bool   `json:"global_builder_implemented"`
			MillionAuthorized  bool   `json:"million_vector_run_authorized"`
			NextStep           string `json:"next_step"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.8A" || evidence.Classification != "source-qualified-global-navigation-feasibility-fixtures" || evidence.QualificationStatus != "passed_source_feasibility_checkpoint" || !evidence.SourceTreesClean || evidence.ServingChanged || evidence.FormatChanged || evidence.ProductionChanged {
		t.Fatalf("invalid global navigation feasibility identity: %+v", evidence)
	}
	if len(evidence.SourceRevisions) != 2 {
		t.Fatalf("global navigation source revisions = %+v", evidence.SourceRevisions)
	}
	for name, revision := range evidence.SourceRevisions {
		if name == "" || !objectID.MatchString(revision) {
			t.Fatalf("invalid global navigation source revision %q=%q", name, revision)
		}
	}
	projection := evidence.Projection
	if projection.Domain != "mycel/hnsw/global-navigation-projection/v1" || projection.Algorithm != "deterministic-signed-hadamard-sampled-coordinates" || projection.Accumulation != "FLOAT64_FIXED_ORDER" || projection.Rounding != "IEEE754_FLOAT32_TIES_TO_EVEN" || !projection.ConfigurationDerived || !digest.MatchString(projection.GoldenSHA) {
		t.Fatalf("invalid global navigation projection fixture: %+v", projection)
	}
	encoded := evidence.SignedInt8
	if encoded.Minimum != -127 || encoded.Maximum != 127 || encoded.ScaleFormat != "FLOAT32" || encoded.Rounding != "TIES_TO_EVEN" || encoded.Accumulation != "EXACT_INT64" || encoded.ScoreAuthority {
		t.Fatalf("invalid signed-int8 navigation fixture: %+v", encoded)
	}
	oracles := evidence.Oracles
	if !oracles.RangeHistogram || !oracles.ProgressiveItems || !oracles.ProgressiveRanges || !oracles.BoundedOutput || oracles.ServingMetadata {
		t.Fatalf("invalid segment coverage oracles: %+v", oracles)
	}
	invariants := evidence.Invariants
	if !invariants.Float32Authority || invariants.ExactNavigation || invariants.ProjectedPublic || invariants.CandidateRaised || invariants.MemoryRaised || invariants.DefaultsEnabled {
		t.Fatalf("global navigation feasibility weakened invariants: %+v", invariants)
	}
	validation := evidence.Validation
	if !validation.SerialTests || !validation.Race || !validation.Docs || validation.Scenario != "SR-ANN-MATRIX-001" || validation.ScenarioStatus != "passed" || !digest.MatchString(validation.ReportSHA) || !digest.MatchString(validation.ContractSHA) || !validation.RedactionPassed || !validation.OutputBounded || len(validation.CompletedChecks) != 4 {
		t.Fatalf("invalid global navigation feasibility validation: %+v", validation)
	}
	expectedChecks := map[string]struct{}{
		"ann-global-navigation-projection-deterministic": {},
		"ann-global-navigation-int8-bounded":             {},
		"ann-segment-coverage-oracles-bounded":           {},
		"ann-global-navigation-fixture-evidence-pinned":  {},
	}
	for _, check := range validation.CompletedChecks {
		if _, ok := expectedChecks[check]; !ok {
			t.Fatalf("unexpected global navigation feasibility check %q", check)
		}
		delete(expectedChecks, check)
	}
	if len(expectedChecks) != 0 {
		t.Fatalf("missing global navigation feasibility checks: %+v", expectedChecks)
	}
	if evidence.Decision.DimensionSelected || evidence.Decision.EncodingSelected || evidence.Decision.BuilderImplemented || evidence.Decision.MillionAuthorized || evidence.Decision.NextStep == "" {
		t.Fatalf("invalid global navigation feasibility decision: %+v", evidence.Decision)
	}
}

func TestPhase6H8APackedGlobalNavigationSourceBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h8a-packed-global-navigation-source.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		SchemaVersion       int               `json:"schema_version"`
		Phase               string            `json:"phase"`
		Classification      string            `json:"classification"`
		QualificationStatus string            `json:"qualification_status"`
		SourceRevisions     map[string]string `json:"source_revisions"`
		SourceTreesClean    bool              `json:"source_trees_clean"`
		ServingChanged      bool              `json:"serving_behavior_changed"`
		FormatChanged       bool              `json:"physical_format_changed"`
		ProductionChanged   bool              `json:"production_policy_changed"`
		Builder             struct {
			QualificationOnly   bool `json:"qualification_only"`
			Streaming           bool `json:"streaming_sorted_identities"`
			StrictPopulation    bool `json:"strict_admitted_population"`
			IdentityBytes       int  `json:"packed_identity_bytes"`
			LevelBytes          int  `json:"packed_level_bytes"`
			OffsetBytes         int  `json:"packed_offset_bytes"`
			NeighborBytes       int  `json:"packed_neighbor_ordinal_bytes"`
			LevelZeroSlots      int  `json:"level_zero_slots"`
			UpperSlots          int  `json:"upper_level_slots"`
			CrossRange          bool `json:"cross_range_adjacency"`
			Repair              bool `json:"targeted_level_zero_repair"`
			CandidateExtension  bool `json:"candidate_extension_supported"`
			NonDirectNavigation bool `json:"non_direct_navigation_supported"`
		} `json:"builder"`
		Encodings struct {
			Float32 struct {
				Supported bool   `json:"supported_in_feasibility_builder"`
				SHA       string `json:"topology_fixture_sha256"`
			} `json:"float32"`
			SignedInt8 struct {
				Supported bool   `json:"supported_in_feasibility_builder"`
				SHA       string `json:"topology_fixture_sha256"`
			} `json:"signed_int8"`
		} `json:"navigation_encodings"`
		Search struct {
			EntryPoint      bool `json:"single_logical_entry_point"`
			Frontier        bool `json:"single_execution_wide_frontier"`
			InnerProduct    bool `json:"inner_product_supported"`
			Cosine          bool `json:"cosine_supported"`
			SquaredL2       bool `json:"squared_l2_supported"`
			Eligibility     bool `json:"eligibility_supported"`
			Cancellation    bool `json:"context_cancellation_supported"`
			CandidateBudget bool `json:"hard_candidate_budget_supported"`
			ScoreAuthority  bool `json:"authoritative_score_source"`
		} `json:"search_source"`
		Memory struct {
			Maximum           uint64 `json:"maximum_working_bytes"`
			Workspace         uint64 `json:"reserved_workspace_bytes"`
			Int8Reserved      uint64 `json:"million_vector_256_dimension_signed_int8_reserved_bytes"`
			Int8WithWorkspace uint64 `json:"million_vector_256_dimension_signed_int8_with_workspace_bytes"`
			Float32Reserved   uint64 `json:"million_vector_768_dimension_float32_reserved_bytes"`
			Float32Admitted   bool   `json:"million_vector_768_dimension_float32_admitted"`
			ResidentRecheck   bool   `json:"post_append_resident_recheck"`
		} `json:"memory_admission"`
		Invariants struct {
			Float32Authority bool `json:"authoritative_float32_unchanged"`
			ExactNavigation  bool `json:"exact_uses_global_navigation"`
			NavigationPublic bool `json:"navigation_scores_public"`
			CandidateRaised  bool `json:"candidate_ceiling_raised"`
			MemoryRaised     bool `json:"memory_ceiling_raised"`
			Generation       bool `json:"physical_generation_published"`
			DefaultsEnabled  bool `json:"adaptive_defaults_enabled"`
		} `json:"invariants"`
		Validation struct {
			SerialTests     bool     `json:"serial_make_test_passed"`
			Race            bool     `json:"focused_race_passed"`
			Docs            bool     `json:"docs_check_passed"`
			Scenario        string   `json:"lab_scenario"`
			ScenarioStatus  string   `json:"lab_scenario_status"`
			ReportSHA       string   `json:"lab_report_sha256"`
			ContractSHA     string   `json:"lab_contract_sha256"`
			RedactionPassed bool     `json:"redaction_passed"`
			OutputBounded   bool     `json:"output_bounded"`
			CompletedChecks []string `json:"completed_checks"`
		} `json:"validation"`
		Decision struct {
			BuilderComplete bool   `json:"global_builder_source_checkpoint_complete"`
			Dimension       bool   `json:"projection_dimension_selected"`
			Encoding        bool   `json:"navigation_encoding_selected"`
			Format          bool   `json:"physical_format_selected"`
			Serving         bool   `json:"serving_integration_authorized"`
			Million         bool   `json:"million_vector_run_authorized"`
			NextStep        string `json:"next_step"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.8A" || evidence.Classification != "source-qualified-packed-global-navigation-builder-search" || evidence.QualificationStatus != "passed_source_builder_checkpoint" || !evidence.SourceTreesClean || evidence.ServingChanged || evidence.FormatChanged || evidence.ProductionChanged {
		t.Fatalf("invalid packed global navigation identity: %+v", evidence)
	}
	if len(evidence.SourceRevisions) != 2 {
		t.Fatalf("packed global source revisions = %+v", evidence.SourceRevisions)
	}
	for name, revision := range evidence.SourceRevisions {
		if name == "" || !objectID.MatchString(revision) {
			t.Fatalf("invalid packed global source revision %q=%q", name, revision)
		}
	}
	builder := evidence.Builder
	if !builder.QualificationOnly || !builder.Streaming || !builder.StrictPopulation || builder.IdentityBytes != 16 || builder.LevelBytes != 1 || builder.OffsetBytes != 4 || builder.NeighborBytes != 4 || builder.LevelZeroSlots != 32 || builder.UpperSlots != 16 || !builder.CrossRange || !builder.Repair || builder.CandidateExtension || builder.NonDirectNavigation {
		t.Fatalf("invalid packed global builder contract: %+v", builder)
	}
	if !evidence.Encodings.Float32.Supported || !evidence.Encodings.SignedInt8.Supported || !digest.MatchString(evidence.Encodings.Float32.SHA) || !digest.MatchString(evidence.Encodings.SignedInt8.SHA) || evidence.Encodings.Float32.SHA == evidence.Encodings.SignedInt8.SHA {
		t.Fatalf("invalid packed global encoding fixtures: %+v", evidence.Encodings)
	}
	search := evidence.Search
	if !search.EntryPoint || !search.Frontier || !search.InnerProduct || !search.Cosine || !search.SquaredL2 || !search.Eligibility || !search.Cancellation || !search.CandidateBudget || search.ScoreAuthority {
		t.Fatalf("invalid packed global search source: %+v", search)
	}
	memory := evidence.Memory
	if memory.Maximum != 512<<20 || memory.Workspace != 32<<20 || memory.Int8Reserved != 413266688 || memory.Int8WithWorkspace != memory.Int8Reserved+memory.Workspace || memory.Int8WithWorkspace > memory.Maximum || memory.Float32Reserved != 3225266688 || memory.Float32Admitted || !memory.ResidentRecheck {
		t.Fatalf("invalid packed global memory admission: %+v", memory)
	}
	invariants := evidence.Invariants
	if !invariants.Float32Authority || invariants.ExactNavigation || invariants.NavigationPublic || invariants.CandidateRaised || invariants.MemoryRaised || invariants.Generation || invariants.DefaultsEnabled {
		t.Fatalf("packed global source weakened invariants: %+v", invariants)
	}
	validation := evidence.Validation
	if !validation.SerialTests || !validation.Race || !validation.Docs || validation.Scenario != "SR-ANN-MATRIX-001" || validation.ScenarioStatus != "passed" || !digest.MatchString(validation.ReportSHA) || !digest.MatchString(validation.ContractSHA) || !validation.RedactionPassed || !validation.OutputBounded || len(validation.CompletedChecks) != 4 {
		t.Fatalf("invalid packed global validation: %+v", validation)
	}
	checks := map[string]struct{}{
		"ann-global-navigation-packed-builder-deterministic": {},
		"ann-global-navigation-cross-range-topology":         {},
		"ann-global-navigation-search-source-bounded":        {},
		"ann-global-navigation-memory-admission-bounded":     {},
	}
	for _, check := range validation.CompletedChecks {
		if _, ok := checks[check]; !ok {
			t.Fatalf("unexpected packed global check %q", check)
		}
		delete(checks, check)
	}
	if len(checks) != 0 {
		t.Fatalf("missing packed global checks: %+v", checks)
	}
	decision := evidence.Decision
	if !decision.BuilderComplete || decision.Dimension || decision.Encoding || decision.Format || decision.Serving || decision.Million || decision.NextStep == "" {
		t.Fatalf("invalid packed global decision: %+v", decision)
	}
}

func TestPhase6H8AGlobalNavigation100KStressMatrixBaseline(t *testing.T) {
	path := filepath.Join("..", "..", "..", "docs", "implementation", "unreleased", "semantic-refactoring", "baselines", "phase6h8a-global-navigation-100k-stress-matrix-arm64.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var evidence struct {
		SchemaVersion       int               `json:"schema_version"`
		Phase               string            `json:"phase"`
		Classification      string            `json:"classification"`
		QualificationStatus string            `json:"qualification_status"`
		SourceRevisions     map[string]string `json:"source_revisions"`
		PostRunRevisions    map[string]string `json:"post_run_validation_revisions"`
		SourceTreesClean    bool              `json:"source_trees_clean_during_measurement"`
		Environment         struct {
			GOOS           string `json:"goos"`
			GOARCH         string `json:"goarch"`
			CPU            string `json:"cpu"`
			LogicalCPUs    int    `json:"logical_cpus"`
			Memory         uint64 `json:"total_memory_bytes"`
			Classification string `json:"latency_classification"`
		} `json:"environment"`
		Dataset struct {
			ID          string   `json:"id"`
			Class       string   `json:"class"`
			Metric      string   `json:"metric"`
			Population  int      `json:"population"`
			Dimensions  int      `json:"dimensions"`
			Queries     int      `json:"queries"`
			Selectivity []uint32 `json:"selectivity_basis_points"`
			DatasetSHA  string   `json:"dataset_sha256"`
			TruthSHA    string   `json:"ground_truth_sha256"`
		} `json:"dataset"`
		Configuration struct {
			M                int      `json:"maximum_connections"`
			M0               int      `json:"maximum_base_connections"`
			Construction     int      `json:"construction_effort"`
			Selection        string   `json:"neighbor_selection_mode"`
			Extension        bool     `json:"candidate_extension"`
			Navigation       string   `json:"navigation_mode"`
			CandidateBudget  uint64   `json:"candidate_budget"`
			ExactThreshold   int      `json:"exact_filtered_candidate_threshold"`
			ExactSelectivity []uint32 `json:"exact_fallback_selectivity_basis_points"`
			Reranking        bool     `json:"authoritative_float32_reranking"`
			ScoresPublic     bool     `json:"navigation_scores_public"`
		} `json:"fixed_configuration"`
		Gate struct {
			Recall         float64 `json:"minimum_recall_at_10_every_selectivity"`
			P95            int64   `json:"maximum_p95_nanoseconds_for_headroom"`
			Candidates     uint64  `json:"maximum_candidates_per_search_for_headroom"`
			Memory         uint64  `json:"maximum_working_bytes"`
			ZeroTruncation bool    `json:"zero_truncation_required"`
		} `json:"advancement_gate"`
		Independent struct {
			Segments  int                `json:"segment_count"`
			Effort    int                `json:"search_effort_per_segment"`
			Recall    map[string]float64 `json:"recall_at_10_by_selectivity"`
			P95       int64              `json:"p95_nanoseconds"`
			Truncated int                `json:"truncated_searches"`
			Qualified bool               `json:"advancement_qualified"`
		} `json:"independent_segment_baseline"`
		Candidates []struct {
			ID                  string             `json:"configuration_id"`
			Projection          string             `json:"projection"`
			Encoding            string             `json:"encoding"`
			Dimensions          int                `json:"navigation_dimensions"`
			Efforts             []int              `json:"search_efforts"`
			Resident            uint64             `json:"resident_graph_bytes"`
			Admitted            uint64             `json:"admitted_working_bytes"`
			GraphSHA            string             `json:"graph_sha256"`
			ResultSHA           string             `json:"result_sha256"`
			Recall1600          map[string]float64 `json:"recall_at_10_at_effort_1600"`
			Recall4096          map[string]float64 `json:"recall_at_10_at_effort_4096"`
			P951600             map[string]int64   `json:"p95_nanoseconds_at_effort_1600"`
			P954096             map[string]int64   `json:"p95_nanoseconds_at_effort_4096"`
			MaximumExamined1600 uint64             `json:"maximum_examined_per_search_at_effort_1600"`
			MaximumExamined4096 uint64             `json:"maximum_examined_per_search_at_effort_4096"`
			Truncated           int                `json:"truncated_searches"`
			MillionReserved     uint64             `json:"million_vector_reserved_graph_bytes"`
			MillionAdmitted     bool               `json:"million_vector_memory_admitted"`
			QualifiedEfforts    []int              `json:"qualified_efforts"`
			Qualified           bool               `json:"advancement_qualified"`
		} `json:"candidate_runs"`
		Conclusions struct {
			QuantizationPrimary bool `json:"signed_int8_quantization_is_primary_failure"`
			ProjectionLoss      bool `json:"projection_is_quality_loss_source"`
			TopologyPasses      bool `json:"single_global_m16_topology_meets_stress_gate"`
			TopologyEquivalent  bool `json:"packed_implementation_matches_object_graph_topology"`
			SmallerDominated    bool `json:"smaller_projection_dimensions_dominated_without_run"`
			RepresentativeSkip  bool `json:"representative_datasets_skipped_after_stress_failure"`
			ZeroTruncation      bool `json:"zero_truncation_preserved"`
			CompactMemory       bool `json:"memory_admission_preserved_for_compact_candidates"`
			CandidateRaised     bool `json:"candidate_ceiling_raised"`
			MemoryRaised        bool `json:"memory_ceiling_raised"`
		} `json:"diagnostic_conclusions"`
		Validation struct {
			Scenario          string `json:"lab_scenario"`
			Status            string `json:"lab_scenario_status"`
			ReportSHA         string `json:"lab_report_sha256"`
			ContractSHA       string `json:"lab_contract_sha256"`
			Int8LogSHA        string `json:"lab_int8_256_log_sha256"`
			Float256LogSHA    string `json:"float32_256_log_sha256"`
			Float768LogSHA    string `json:"float32_768_log_sha256"`
			HighEffortLogSHA  string `json:"int8_256_high_effort_log_sha256"`
			OfficialRedaction bool   `json:"official_redaction_passed"`
			ManualRedaction   bool   `json:"manual_log_forbidden_token_scan_passed"`
			OutputBounded     bool   `json:"output_bounded"`
		} `json:"evidence"`
		Decision struct {
			CompactSelected bool     `json:"compact_global_candidate_selected"`
			FullSelected    bool     `json:"full_dimensional_candidate_selected"`
			Dimension       bool     `json:"projection_dimension_selected"`
			Encoding        bool     `json:"navigation_encoding_selected"`
			Format          bool     `json:"physical_format_selected"`
			Serving         bool     `json:"serving_integration_authorized"`
			Million         bool     `json:"million_vector_run_authorized"`
			Review          bool     `json:"next_review_required"`
			Options         []string `json:"next_review_options"`
		} `json:"decision"`
	}
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	objectID := regexp.MustCompile(`^[0-9a-f]{40}$`)
	digest := regexp.MustCompile(`^[0-9a-f]{64}$`)
	if evidence.SchemaVersion != 1 || evidence.Phase != "6H.8A" || evidence.Classification != "development-arm64-global-navigation-100k-stress-matrix" || evidence.QualificationStatus != "failed_advancement_gate" || !evidence.SourceTreesClean {
		t.Fatalf("invalid global matrix identity: %+v", evidence)
	}
	for _, revisions := range []map[string]string{evidence.SourceRevisions, evidence.PostRunRevisions} {
		if len(revisions) != 2 {
			t.Fatalf("global matrix revisions = %+v", revisions)
		}
		for name, revision := range revisions {
			if name == "" || !objectID.MatchString(revision) {
				t.Fatalf("invalid global matrix revision %q=%q", name, revision)
			}
		}
	}
	if evidence.Environment.GOOS != "darwin" || evidence.Environment.GOARCH != "arm64" || evidence.Environment.CPU == "" || evidence.Environment.LogicalCPUs < 1 || evidence.Environment.Memory < 16<<30 || evidence.Environment.Classification != "development_directional_only" {
		t.Fatalf("invalid global matrix environment: %+v", evidence.Environment)
	}
	if evidence.Dataset.ID != "ann-stress-random-ip-100k-768-v1" || evidence.Dataset.Class != "STRESS" || evidence.Dataset.Metric != "INNER_PRODUCT" || evidence.Dataset.Population != 100000 || evidence.Dataset.Dimensions != 768 || evidence.Dataset.Queries != 100 || !reflect.DeepEqual(evidence.Dataset.Selectivity, []uint32{10000, 1000, 100, 10}) || !digest.MatchString(evidence.Dataset.DatasetSHA) || !digest.MatchString(evidence.Dataset.TruthSHA) {
		t.Fatalf("invalid global matrix dataset: %+v", evidence.Dataset)
	}
	configuration := evidence.Configuration
	if configuration.M != 16 || configuration.M0 != 32 || configuration.Construction != 200 || configuration.Selection != "DIVERSIFIED" || configuration.Extension || configuration.Navigation != "DIRECT_METRIC" || configuration.CandidateBudget != 500000 || configuration.ExactThreshold != 256 || !reflect.DeepEqual(configuration.ExactSelectivity, []uint32{10}) || !configuration.Reranking || configuration.ScoresPublic {
		t.Fatalf("invalid global matrix configuration: %+v", configuration)
	}
	if evidence.Gate.Recall != 0.98 || evidence.Gate.P95 != int64(25*time.Millisecond) || evidence.Gate.Candidates != 250000 || evidence.Gate.Memory != 512<<20 || !evidence.Gate.ZeroTruncation {
		t.Fatalf("invalid global matrix gate: %+v", evidence.Gate)
	}
	if evidence.Independent.Segments != 4 || evidence.Independent.Effort != 1600 || evidence.Independent.Recall["10000"] != 0.971 || evidence.Independent.Recall["1000"] != 0.973 || evidence.Independent.P95 != 43675000 || evidence.Independent.Truncated != 0 || evidence.Independent.Qualified {
		t.Fatalf("invalid independent baseline: %+v", evidence.Independent)
	}
	if len(evidence.Candidates) != 4 {
		t.Fatalf("global matrix candidates = %d", len(evidence.Candidates))
	}
	byID := make(map[string]struct {
		recall float64
		p95    int64
	})
	for _, candidate := range evidence.Candidates {
		if !digest.MatchString(candidate.GraphSHA) || !digest.MatchString(candidate.ResultSHA) || candidate.Resident == 0 || candidate.Admitted <= candidate.Resident || candidate.Admitted > evidence.Gate.Memory || candidate.Truncated != 0 || len(candidate.QualifiedEfforts) != 0 || candidate.Qualified {
			t.Fatalf("invalid global matrix candidate: %+v", candidate)
		}
		recall, p95 := candidate.Recall1600["10000"], candidate.P951600["10000"]
		if candidate.ID == "global-signed_int8-d256-xf256-high-effort" {
			recall, p95 = candidate.Recall4096["10000"], candidate.P954096["10000"]
		}
		byID[candidate.ID] = struct {
			recall float64
			p95    int64
		}{recall: recall, p95: p95}
	}
	if byID["global-signed_int8-d256-xf256"].recall != 0.444 || byID["global-signed_int8-d256-xf256-high-effort"].recall != 0.667 || byID["global-float32-d256-xf256"].recall != 0.427 || byID["global-float32-d768-xf256"].recall != 0.688 || byID["global-signed_int8-d256-xf256-high-effort"].p95 != 25788876 || byID["global-float32-d768-xf256"].p95 != 40655875 {
		t.Fatalf("unexpected global matrix finalist summaries: %+v", byID)
	}
	full := evidence.Candidates[3]
	if full.ID != "global-float32-d768-xf256" || full.MillionReserved != 3225266688 || full.MillionAdmitted {
		t.Fatalf("invalid full-dimensional control: %+v", full)
	}
	conclusions := evidence.Conclusions
	if conclusions.QuantizationPrimary || !conclusions.ProjectionLoss || conclusions.TopologyPasses || !conclusions.TopologyEquivalent || !conclusions.SmallerDominated || !conclusions.RepresentativeSkip || !conclusions.ZeroTruncation || !conclusions.CompactMemory || conclusions.CandidateRaised || conclusions.MemoryRaised {
		t.Fatalf("invalid global matrix conclusions: %+v", conclusions)
	}
	validation := evidence.Validation
	if validation.Scenario != "SR-ANN-GLOBAL-MATRIX-001" || validation.Status != "passed_evidence_capture_candidate_failed_gate" || !digest.MatchString(validation.ReportSHA) || !digest.MatchString(validation.ContractSHA) || !digest.MatchString(validation.Int8LogSHA) || !digest.MatchString(validation.Float256LogSHA) || !digest.MatchString(validation.Float768LogSHA) || !digest.MatchString(validation.HighEffortLogSHA) || !validation.OfficialRedaction || !validation.ManualRedaction || !validation.OutputBounded {
		t.Fatalf("invalid global matrix validation: %+v", validation)
	}
	decision := evidence.Decision
	if decision.CompactSelected || decision.FullSelected || decision.Dimension || decision.Encoding || decision.Format || decision.Serving || decision.Million || !decision.Review || len(decision.Options) < 3 {
		t.Fatalf("invalid global matrix decision: %+v", decision)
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
