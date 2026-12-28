package model

import (
	"testing"

	"github.com/google/uuid"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	retrievalmodel "github.com/myceldb/mycel/internal/retrieval/model"
)

func validVersion() Version {
	profileID, versionID := ProfileID(uuid.NewString()), VersionID(uuid.NewString())
	return Version{
		ID: versionID, ProfileID: profileID, Version: 1, SpaceID: "space-a", DomainID: uuid.NewString(),
		Parameters: []ParameterDefinition{{Name: "query", ValueType: "STRING", Required: true}, {Name: "query_vector", ValueType: "TYPED_VECTOR", EmbeddingTypeID: "type-a", EmbeddingTypeFingerprint: "sha256:" + repeat("a", 64)}},
		RetrievalPaths: []RetrievalPath{
			{ID: "lexical", Stage: PathStageDiscovery, FailurePolicy: PathFailureRequired, Lexical: &LexicalPath{IndexID: indexmodel.IndexID(uuid.NewString()), IndexVersionID: indexmodel.IndexVersionID(uuid.NewString()), QueryParameter: "query", Ranking: indexmodel.LexicalRankingConfiguration{Algorithm: indexmodel.LexicalRankingBM25}, CandidateLimit: 100}},
			{ID: "semantic", Stage: PathStageDiscovery, FailurePolicy: PathFailureAllowDegradation, Vector: &VectorPath{IndexID: indexmodel.IndexID(uuid.NewString()), IndexVersionID: indexmodel.IndexVersionID(uuid.NewString()), QueryVectorParameter: "query_vector", EmbeddingTypeID: "type-a", EmbeddingTypeFingerprint: "sha256:" + repeat("a", 64), CandidateLimit: 50}},
		},
		Projection: Projection{Target: ProjectionMatchedEntity, Deduplicate: true},
		Fusion:     Fusion{Algorithm: FusionWeightedReciprocalRank, ReciprocalRankConstant: 60, Inputs: []FusionInput{{PathID: "lexical", Weight: 0.6}, {PathID: "semantic", Weight: 0.4}}, ResultLimit: 20},
		Policy:     RetrievalPolicyForTest(), Lifecycle: VersionLifecyclePreparing,
	}
}

func RetrievalPolicyForTest() retrievalmodel.RetrievalPolicy {
	return retrievalmodel.RetrievalPolicy{Freshness: retrievalmodel.FreshnessCurrentOnly, Coverage: retrievalmodel.CoverageSnapshotComplete, Accuracy: retrievalmodel.AccuracyExact, PartialResults: retrievalmodel.PartialResultsDisallow}
}

func TestVersionAcceptsCatalogHexEmbeddingFingerprint(t *testing.T) {
	value := validVersion()
	fingerprint := repeat("a", 64)
	value.Parameters[1].EmbeddingTypeFingerprint = fingerprint
	value.RetrievalPaths[1].Vector.EmbeddingTypeFingerprint = fingerprint
	if err := value.Validate(); err != nil {
		t.Fatalf("Validate() rejected catalog embedding fingerprint: %v", err)
	}
}

func TestVersionValidationAndFingerprintAreDeterministic(t *testing.T) {
	value := validVersion().Normalized()
	if err := value.Validate(); err != nil {
		t.Fatalf("Validate() error = %v", err)
	}
	first, err := StructuralFingerprint(value)
	if err != nil {
		t.Fatal(err)
	}
	value.RetrievalPaths[0], value.RetrievalPaths[1] = value.RetrievalPaths[1], value.RetrievalPaths[0]
	value.Fusion.Inputs[0], value.Fusion.Inputs[1] = value.Fusion.Inputs[1], value.Fusion.Inputs[0]
	second, err := StructuralFingerprint(value)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatalf("fingerprints differ: %q / %q", first, second)
	}
}

func TestVersionRejectsUnsafeProfileShapes(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Version)
	}{
		{"missing vector fingerprint", func(v *Version) { v.Parameters[1].EmbeddingTypeFingerprint = "" }},
		{"unknown fusion path", func(v *Version) { v.Fusion.Inputs[0].PathID = "missing" }},
		{"all zero weights", func(v *Version) {
			for i := range v.Fusion.Inputs {
				v.Fusion.Inputs[i].Weight = 0
			}
		}},
		{"refinement without input", func(v *Version) { v.RetrievalPaths[0].Stage = PathStageRefinement }},
		{"invalid traversal bound", func(v *Version) {
			v.GraphTraversals = []GraphTraversal{{ID: "expand", Role: GraphRoleExpansion, InputPathIDs: []string{"lexical"}, EdgeTypeID: uuid.NewString(), Direction: GraphDirectionOutgoing, MinimumDepth: 1, MaximumDepth: 33, MaximumExpandedEntities: 10}}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			value := validVersion()
			test.mutate(&value)
			if err := value.Validate(); err == nil {
				t.Fatal("Validate() returned nil")
			}
		})
	}
}

func TestProfileVersionRejectsApproximateAndAcceptsAutoAsExact(t *testing.T) {
	approximate := validVersion()
	approximate.Policy.Accuracy = retrievalmodel.AccuracyApproximate
	if err := approximate.Validate(); err == nil {
		t.Fatal("approximate production profile was accepted")
	}
	auto := validVersion()
	auto.Policy.Accuracy = retrievalmodel.AccuracyAuto
	if err := auto.Validate(); err != nil {
		t.Fatalf("AUTO profile did not resolve through the exact production policy: %v", err)
	}
}

func TestLifecycleTransitionsFailClosed(t *testing.T) {
	if err := ValidateLifecycleTransition(VersionLifecyclePreparing, VersionLifecycleActive); err != nil {
		t.Fatal(err)
	}
	if err := ValidateLifecycleTransition(VersionLifecycleActive, VersionLifecycleRetired); err == nil {
		t.Fatal("active -> retired was accepted")
	}
}

func repeat(value string, count int) string {
	out := ""
	for i := 0; i < count; i++ {
		out += value
	}
	return out
}
