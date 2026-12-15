package graphstorage

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	graph "github.com/myceldb/mycel/internal/graph/model"
	indexmodel "github.com/myceldb/mycel/internal/index/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
)

func TestIndexCatalogChangeBatchFormatFailsClosed(t *testing.T) {
	valid := IndexCatalogChangeBatch{Version: 1, Operation: "CREATE_INDEX", Revision: 1, ResultKind: "INDEX", ResultID: uuid.NewString()}
	payload, err := EncodeIndexCatalogChangeBatch(valid)
	if err != nil || !json.Valid(payload) {
		t.Fatalf("EncodeIndexCatalogChangeBatch() payload=%q error=%v", payload, err)
	}
	invalid := valid
	invalid.Version = 2
	if _, err := EncodeIndexCatalogChangeBatch(invalid); err == nil {
		t.Fatal("unknown index catalog change batch version was accepted")
	}
	invalid = valid
	invalid.Operation = "UNKNOWN"
	if _, err := EncodeIndexCatalogChangeBatch(invalid); err == nil {
		t.Fatal("unknown index catalog operation was accepted")
	}
}

func TestAuthoritativeIndexCatalogHistoryAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	base := schemamodel.DomainSchema{ID: uuid.New(), DomainID: domainID, Name: "documents", Mode: schemamodel.SchemaModeStrict, Catalog: schemamodel.DomainCatalog{Revision: 1}}
	base = base.Normalize()
	commitSchema(t, ctx, store, base, 0, 0, "index-catalog-base", ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{"change":"schema.base"}`)})

	updated := cloneDomainSchema(base).Normalize()
	updated.Catalog.Revision = 2
	now := time.Date(2027, 3, 4, 5, 6, 7, 0, time.UTC)
	indexID := indexmodel.IndexID(uuid.NewString())
	versionID := indexmodel.IndexVersionID(uuid.NewString())
	populationID := indexmodel.SecurityPopulationID(uuid.NewString())
	populationVersionID := indexmodel.SecurityPopulationVersionID(uuid.NewString())
	fingerprint, _ := indexmodel.RequestDigest("contract")
	populationVersion := indexmodel.SecurityPopulationVersion{
		ID: populationVersionID, SecurityPopulationID: populationID, Version: 1, SpaceID: "space-a", DomainID: domainID.String(),
		Class: indexmodel.SecurityPopulationHomogeneous, MembershipPolicyFingerprint: fingerprint,
		Revision: 2, CreateTime: now,
	}
	population := indexmodel.SecurityPopulation{
		ID: populationID, SpaceID: "space-a", DomainID: domainID.String(), CurrentVersionID: populationVersionID,
		Revision: 2, CreateTime: now, UpdateTime: now,
	}
	index := indexmodel.Index{
		ID: indexID, SpaceID: "space-a", DomainID: domainID.String(), Key: "primary", DisplayName: "Primary",
		Kind: indexmodel.KindVector, Revision: 2, CreateTime: now, UpdateTime: now,
	}
	index.ETag, err = indexmodel.IndexETag(index)
	if err != nil {
		t.Fatal(err)
	}
	version := indexmodel.Version{
		ID: versionID, IndexID: indexID, Version: 1, SpaceID: "space-a", DomainID: domainID.String(), Kind: indexmodel.KindVector,
		Membership:           indexmodel.MembershipDefinition{EmbeddingDefinitionVersionIDs: []string{uuid.NewString()}},
		Partitioning:         indexmodel.PartitionDefinition{Mode: indexmodel.PartitionModeSingle, MissingValuePolicy: indexmodel.MissingPartitionValueReject},
		VectorConfiguration:  indexmodel.VectorConfiguration{EmbeddingTypeID: uuid.NewString(), EmbeddingTypeFingerprint: fingerprint, Metric: indexmodel.MetricCosine, PermittedAlgorithms: []indexmodel.Algorithm{indexmodel.AlgorithmFlat}},
		SecurityPopulation:   indexmodel.SecurityPopulationBinding{SecurityPopulationID: populationID, SecurityPopulationVersionID: populationVersionID, MembershipPolicyFingerprint: fingerprint},
		ResolvedDependencies: []catalogmodel.ResolvedDependency{{Identity: catalogmodel.ResourceIdentity{ResourceType: "embedding_definition", ResourceID: uuid.NewString(), VersionID: uuid.NewString()}, StructuralFingerprint: fingerprint, DependencyKind: "INDEX_MEMBERSHIP"}},
		Lifecycle:            indexmodel.VersionLifecyclePreparing, Readiness: catalogmodel.ReadinessPending, Revision: 2, CreateTime: now, UpdateTime: now,
	}
	version.StructuralFingerprint, err = indexmodel.StructuralFingerprint(version)
	if err != nil {
		t.Fatal(err)
	}
	version.ETag, err = indexmodel.VersionETag(version)
	if err != nil {
		t.Fatal(err)
	}
	operationID := indexmodel.OperationID(uuid.NewString())
	operation := indexmodel.OperationIntent{ID: operationID, Kind: indexmodel.OperationBuildVersion, State: indexmodel.OperationPending, TargetIndexID: indexID, TargetVersionID: versionID, LogicalRevision: 2, CreateTime: now, UpdateTime: now}
	updated.Catalog.Indexes[indexID] = index
	updated.Catalog.IndexVersions[versionID] = version
	updated.Catalog.SecurityPopulations[populationID] = population
	updated.Catalog.SecurityPopulationVersions[populationVersionID] = populationVersion
	updated.Catalog.IndexOperations[operationID] = operation
	updated.Catalog.IndexIdempotency["principal\x00create"] = indexmodel.IdempotencyRecord{PrincipalID: "principal", Key: "create", RequestDigest: fingerprint, CommandID: "index-catalog-update", CommittedRevision: 2, ResultKind: "INDEX_VERSION", ResultID: string(versionID)}
	changePayload, err := EncodeIndexCatalogChangeBatch(IndexCatalogChangeBatch{Version: 1, Operation: "CREATE_INDEX_VERSION", Revision: 2, ResultKind: "INDEX_VERSION", ResultID: string(versionID), SecondaryResultID: string(operationID)})
	if err != nil {
		t.Fatal(err)
	}
	commitSchema(t, ctx, store, updated, 1, 1, "index-catalog-update", ChangeBatchInput{Kind: ChangeBatchKindIndexCatalog, Payload: changePayload})

	historical, revision, err := store.GetDomainSchemaAt(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 1 || len(historical.Catalog.Indexes) != 0 {
		t.Fatalf("historical catalog revision=%d indexes=%d", revision, len(historical.Catalog.Indexes))
	}
	current, revision, err := store.GetDomainSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 2 || current.Catalog.IndexVersions[versionID].StructuralFingerprint != version.StructuralFingerprint {
		t.Fatalf("current catalog revision=%d version=%#v", revision, current.Catalog.IndexVersions[versionID])
	}
	snapshots, err := store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 2 || snapshots[1].Commit.Revision != 2 || snapshots[1].Commit.ParticipatingFamilies[0].Family != FamilyDomainSchema || snapshots[1].ChangeBatch.Kind != ChangeBatchKindIndexCatalog || string(snapshots[1].ChangeBatch.Payload) != string(changePayload) {
		t.Fatalf("transaction snapshots = %#v", snapshots)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	current, revision, err = store.GetDomainSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 2 || current.Catalog.Indexes[indexID].ETag != index.ETag || current.Catalog.SecurityPopulationVersions[populationVersionID].MembershipPolicyFingerprint != fingerprint {
		t.Fatalf("recovered index catalog revision=%d catalog=%#v", revision, current.Catalog)
	}
}

func commitSchema(t *testing.T, ctx context.Context, store *LocalStore, value schemamodel.DomainSchema, expectedRevision, expectedCatalogRevision uint64, commandID string, changeBatch ChangeBatchInput) {
	t.Helper()
	tx, err := store.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.SetIdentity(commandID, uuid.NewSHA1(uuid.NameSpaceURL, []byte(commandID))); err != nil {
		t.Fatal(err)
	}
	if err := tx.SetChangeBatch(changeBatch); err != nil {
		t.Fatal(err)
	}
	tx.ExpectRevisionFence(RevisionFence{Kind: "domain", ID: value.DomainID, Revision: expectedRevision})
	tx.ExpectDomainSchemaCatalogRevision(expectedCatalogRevision)
	if err := tx.PutDomainSchema(value); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}
