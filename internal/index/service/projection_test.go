package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	indexstorage "github.com/myceldb/mycel/internal/index/storage"
	"github.com/myceldb/mycel/internal/projection"
)

func TestVectorIndexProjectionDefinitionFrontierAndReplicaStatus(t *testing.T) {
	version := projectionVersion(t)
	definition, err := ProjectionDefinition(version, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	if definition.Kind != projection.KindVectorIndex || definition.ConfigurationHash != version.StructuralFingerprint || definition.MaterializerVersion != indexstorage.MaterializerVersion {
		t.Fatalf("definition = %#v", definition)
	}
	definitionRecord, err := ProjectionDefinitionRecord(version, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	frontierRecord, err := ProjectionFrontierRecord(definition, 12)
	if err != nil {
		t.Fatal(err)
	}
	population := version.SecurityPopulation
	partitionID := indexmodel.StablePartitionID(version.ID, indexmodel.SinglePartitionKey)
	generation := indexmodel.Generation{
		IndexVersionID: version.ID, PartitionID: partitionID, PartitionKey: indexmodel.SinglePartitionKey,
		NodeID: 7, BuildEpoch: 1, Algorithm: indexmodel.AlgorithmFlat, State: indexmodel.GenerationStateReady,
		BuildRevision: 10, AppliedRevision: 12, DurableRevision: 12, ManifestDigest: digestForProjection(t, "manifest"),
		SecurityPopulation: population, CreateTime: time.Now().UTC(), UpdateTime: time.Now().UTC(),
	}
	generation.ID = indexmodel.StableGenerationID(version.ID, generation.PartitionKey, generation.NodeID, generation.BuildEpoch, generation.Algorithm)
	status, err := ProjectionReplicaStatus(definition, generation, "7", 12, 3)
	if err != nil {
		t.Fatal(err)
	}
	statusRecord, err := ProjectionReplicaStatusRecord(status)
	if err != nil {
		t.Fatal(err)
	}
	registry := projection.NewRegistry()
	for _, record := range []projection.Record{definitionRecord, frontierRecord, statusRecord} {
		if err := registry.ApplyRecord(context.Background(), record); err != nil {
			t.Fatal(err)
		}
	}
	readiness, err := registry.Readiness(definition.ID, "7", projection.ReadinessRequirement{Required: projection.Frontier{Revision: 12}, ConfigurationEpoch: 1, MaterializerVersion: indexstorage.MaterializerVersion, FencingEpoch: 3})
	if err != nil {
		t.Fatal(err)
	}
	if readiness.State != projection.StateReady || len(readiness.Reasons) != 0 {
		t.Fatalf("readiness = %#v", readiness)
	}
}

func projectionVersion(t *testing.T) indexmodel.Version {
	t.Helper()
	fingerprint := digestForProjection(t, "contract")
	populationID := indexmodel.StableSecurityPopulationID("space", "00000000-0000-0000-0000-000000000401")
	now := time.Now().UTC()
	version := indexmodel.Version{
		ID: indexmodel.StableIndexVersionID("projection-version"), IndexID: indexmodel.StableIndexID("projection-index"), Version: 1,
		SpaceID: "space", DomainID: "00000000-0000-0000-0000-000000000401", Kind: indexmodel.KindVector,
		Membership:          indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{uuid.NewString()}},
		Partitioning:        indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		VectorConfiguration: indexmodel.VectorConfiguration{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: fingerprint, Metric: indexmodel.MetricCosine, PermittedAlgorithms: []indexmodel.Algorithm{indexmodel.AlgorithmFlat}},
		SecurityPopulation:  indexmodel.SecurityPopulationBinding{SecurityPopulationID: populationID, SecurityPopulationVersionID: indexmodel.StableSecurityPopulationVersionID(populationID, 1, fingerprint), MembershipPolicyFingerprint: fingerprint},
		Lifecycle:           indexmodel.VersionLifecyclePreparing, Readiness: catalogmodel.ReadinessPending, Revision: 2, CreateTime: now, UpdateTime: now,
	}
	var err error
	version.StructuralFingerprint, err = indexmodel.StructuralFingerprint(version)
	if err != nil {
		t.Fatal(err)
	}
	version.ETag, err = indexmodel.VersionETag(version)
	if err != nil {
		t.Fatal(err)
	}
	return version
}

func digestForProjection(t *testing.T, value string) string {
	t.Helper()
	digest, err := indexmodel.RequestDigest(value)
	if err != nil {
		t.Fatal(err)
	}
	return digest
}
