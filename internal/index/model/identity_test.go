package model

import (
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestStableLogicalAndLocalIndexIdentities(t *testing.T) {
	indexID := StableIndexID("command-a")
	if indexID != StableIndexID("command-a") || indexID == StableIndexID("command-b") {
		t.Fatalf("unstable index IDs: %q", indexID)
	}
	versionID := StableIndexVersionID("version-command")
	partitionID := StablePartitionID(versionID, "")
	if partitionID != StablePartitionID(versionID, SinglePartitionKey) {
		t.Fatalf("single partition identity differs: %q", partitionID)
	}
	generationID := StableGenerationID(versionID, "", 7, 3, AlgorithmFlat)
	if generationID != StableGenerationID(versionID, SinglePartitionKey, 7, 3, AlgorithmFlat) {
		t.Fatalf("generation identity differs: %q", generationID)
	}
	if generationID == StableGenerationID(versionID, "", 7, 4, AlgorithmFlat) || generationID == StableGenerationID(versionID, "", 8, 3, AlgorithmFlat) {
		t.Fatal("generation fencing inputs did not change identity")
	}
	for _, value := range []string{string(indexID), string(versionID), string(partitionID), string(generationID), string(StableSecurityPopulationID("space", uuid.NewString())), string(StableOperationID("command", OperationBuildVersion))} {
		if _, err := uuid.Parse(value); err != nil {
			t.Fatalf("stable identity %q is not a UUID: %v", value, err)
		}
	}
}

func TestGenerationValidationAndLifecycle(t *testing.T) {
	versionID := StableIndexVersionID("version")
	partitionID := StablePartitionID(versionID, SinglePartitionKey)
	populationID := StableSecurityPopulationID("space", uuid.NewString())
	fingerprint := digestOf("population")
	now := time.Now().UTC()
	generation := Generation{
		IndexVersionID: versionID, PartitionID: partitionID, PartitionKey: SinglePartitionKey,
		NodeID: 7, BuildEpoch: 1, Algorithm: AlgorithmFlat, State: GenerationStateReady,
		BuildRevision: 10, AppliedRevision: 12, DurableRevision: 12, ManifestDigest: digestOf("manifest"),
		SecurityPopulation: SecurityPopulationBinding{SecurityPopulationID: populationID, SecurityPopulationVersionID: StableSecurityPopulationVersionID(populationID, 1, fingerprint), MembershipPolicyFingerprint: fingerprint},
		CreateTime:         now, UpdateTime: now,
	}
	generation.ID = StableGenerationID(versionID, generation.PartitionKey, generation.NodeID, generation.BuildEpoch, generation.Algorithm)
	if err := generation.Validate(); err != nil {
		t.Fatalf("Generation.Validate() error = %v", err)
	}
	for _, transition := range [][2]GenerationState{{GenerationStateBuilding, GenerationStateCatchingUp}, {GenerationStateCatchingUp, GenerationStateReady}, {GenerationStateReady, GenerationStateServing}, {GenerationStateServing, GenerationStateSuperseded}} {
		if err := ValidateGenerationTransition(transition[0], transition[1]); err != nil {
			t.Fatalf("ValidateGenerationTransition(%s, %s) error = %v", transition[0], transition[1], err)
		}
	}
	if err := ValidateGenerationTransition(GenerationStateBuilding, GenerationStateServing); err == nil {
		t.Fatal("building generation transitioned directly to serving")
	}
	generation.DurableRevision = 13
	if err := generation.Validate(); err == nil {
		t.Fatal("generation accepted a durable revision beyond applied revision")
	}
}
