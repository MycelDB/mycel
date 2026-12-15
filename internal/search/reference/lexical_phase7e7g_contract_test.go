package reference

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/myceldb/mycel/internal/maintenance/scheduler"
	lexicalmerge "github.com/myceldb/mycel/internal/search/lexical/merge"
	lexicalorchestration "github.com/myceldb/mycel/internal/search/lexical/orchestration"
	lexicalshadow "github.com/myceldb/mycel/internal/search/lexical/shadow"
)

type lexicalPhase7E7GContract struct {
	ContractID    string `json:"contract_id"`
	FormatVersion int    `json:"format_version"`
	Scope         string `json:"scope"`
	Ranking       struct {
		Algorithms                          []string `json:"algorithms"`
		Expressions                         []string `json:"expressions"`
		Ordering                            string   `json:"ordering"`
		NotRequiresExplicitEligibleUniverse bool     `json:"not_requires_explicit_eligible_universe"`
		PhraseRequiresPositions             bool     `json:"phrase_requires_positions"`
	} `json:"ranking"`
	Generation struct {
		ManifestFormatVersion                    uint16 `json:"manifest_format_version"`
		ConditionalPredecessorPublication        bool   `json:"conditional_predecessor_publication"`
		ReaderPinning                            bool   `json:"reader_pinning"`
		ReclamationAfterLastPin                  bool   `json:"reclamation_after_last_pin"`
		StartupDiscardsUnpublishedFiles          bool   `json:"startup_discards_unpublished_files"`
		AtomicCurrentPointer                     bool   `json:"atomic_current_pointer"`
		SizeTieredMerge                          bool   `json:"size_tiered_merge"`
		EncryptionEnvelopeRequiredWhenConfigured bool   `json:"encryption_envelope_required_when_configured"`
		SegmentPlaintextChecksumRetained         bool   `json:"segment_plaintext_checksum_retained"`
		DeterministicPlaintextContentDigest      bool   `json:"deterministic_plaintext_content_digest"`
	} `json:"generation"`
	Orchestration struct {
		ReadyState                      string `json:"ready_state"`
		SnapshotPlusCommittedReplay     bool   `json:"snapshot_plus_committed_replay"`
		SchedulerWorkClass              string `json:"scheduler_work_class"`
		HomogeneousPopulationRequired   bool   `json:"homogeneous_population_required"`
		LegacyServingAuthorityUnchanged bool   `json:"legacy_serving_authority_unchanged"`
	} `json:"orchestration"`
	Shadow struct {
		MaximumQueries                        int  `json:"maximum_queries"`
		MaximumEligibleDocuments              int  `json:"maximum_eligible_documents"`
		MaximumResultsPerQuery                int  `json:"maximum_results_per_query"`
		StopOnFirstMismatch                   bool `json:"stop_on_first_mismatch"`
		RawQueriesForbiddenInReports          bool `json:"raw_queries_forbidden_in_reports"`
		LocalPathsForbiddenInReports          bool `json:"local_paths_forbidden_in_reports"`
		AnalyzerEvidenceRequired              bool `json:"analyzer_evidence_required"`
		DeterministicGenerationDigestRequired bool `json:"deterministic_generation_digest_required"`
	} `json:"shadow"`
	ServingCutoverPhase int `json:"serving_cutover_phase"`
}

func TestLexicalPhase7E7GContract(t *testing.T) {
	path := filepath.Join("testdata", "lexical_phase7e7g_contract_v1.json")
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var contract lexicalPhase7E7GContract
	if err := json.Unmarshal(payload, &contract); err != nil {
		t.Fatal(err)
	}
	if contract.ContractID != "MYCEL-SEMANTIC-LEXICAL-PHASE7E7G-V1" || contract.FormatVersion != 1 || contract.Scope != "NON_SERVING_TARGET" {
		t.Fatalf("unexpected contract identity: %+v", contract)
	}
	if !reflect.DeepEqual(contract.Ranking.Algorithms, []string{"BM25", "BM25F"}) || !reflect.DeepEqual(contract.Ranking.Expressions, []string{"TERM", "FIELD", "KEYWORD", "PHRASE", "AND", "OR", "NOT"}) || contract.Ranking.Ordering != "SCORE_DESC_STABLE_UUID_ASC" || !contract.Ranking.NotRequiresExplicitEligibleUniverse || !contract.Ranking.PhraseRequiresPositions {
		t.Fatalf("ranking contract drifted: %+v", contract.Ranking)
	}
	if contract.Generation.ManifestFormatVersion != lexicalmerge.ManifestFormatVersion || !contract.Generation.ConditionalPredecessorPublication || !contract.Generation.ReaderPinning || !contract.Generation.ReclamationAfterLastPin || !contract.Generation.StartupDiscardsUnpublishedFiles || !contract.Generation.AtomicCurrentPointer || !contract.Generation.SizeTieredMerge || !contract.Generation.EncryptionEnvelopeRequiredWhenConfigured || !contract.Generation.SegmentPlaintextChecksumRetained || !contract.Generation.DeterministicPlaintextContentDigest {
		t.Fatalf("generation contract drifted: %+v", contract.Generation)
	}
	if contract.Orchestration.ReadyState != string(lexicalorchestration.BuildStateReady) || contract.Orchestration.SchedulerWorkClass != string(scheduler.WorkIndexBuild) || !contract.Orchestration.SnapshotPlusCommittedReplay || !contract.Orchestration.HomogeneousPopulationRequired || !contract.Orchestration.LegacyServingAuthorityUnchanged {
		t.Fatalf("orchestration contract drifted: %+v", contract.Orchestration)
	}
	if contract.Shadow.MaximumQueries != lexicalshadow.MaximumQueries || contract.Shadow.MaximumEligibleDocuments != lexicalshadow.MaximumEligibleDocuments || contract.Shadow.MaximumResultsPerQuery != lexicalshadow.MaximumResultsPerQuery || !contract.Shadow.StopOnFirstMismatch || !contract.Shadow.RawQueriesForbiddenInReports || !contract.Shadow.LocalPathsForbiddenInReports || !contract.Shadow.AnalyzerEvidenceRequired || !contract.Shadow.DeterministicGenerationDigestRequired || contract.ServingCutoverPhase != 8 {
		t.Fatalf("shadow/cutover contract drifted: %+v", contract.Shadow)
	}
}
