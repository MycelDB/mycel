package graphstorage

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	graph "github.com/myceldb/mycel/internal/graph/model"
	schemamodel "github.com/myceldb/mycel/internal/schema/model"
	profilemodel "github.com/myceldb/mycel/internal/search/profile/model"
)

func TestSearchProfileCatalogChangeBatchFormatFailsClosed(t *testing.T) {
	valid := SearchProfileCatalogChangeBatch{Version: 1, Operation: "CREATE_SEARCH_PROFILE_VERSION", Revision: 2, ResultKind: "SEARCH_PROFILE_VERSION", ResultID: uuid.NewString()}
	payload, err := EncodeSearchProfileCatalogChangeBatch(valid)
	if err != nil {
		t.Fatalf("EncodeSearchProfileCatalogChangeBatch() error = %v", err)
	}
	if err := validateChangeBatchKind(ChangeBatchKindSearchProfileCatalog, payload); err != nil {
		t.Fatalf("validateChangeBatchKind() error = %v", err)
	}
	invalid := valid
	invalid.Operation = "EXECUTE_SEARCH_PROFILE"
	if _, err := EncodeSearchProfileCatalogChangeBatch(invalid); err == nil {
		t.Fatal("unsupported operation was accepted")
	}
	if err := validateChangeBatchKind(ChangeBatchKindSearchProfileCatalog, []byte(`{"version":1}`)); err == nil {
		t.Fatal("incomplete payload was accepted")
	}
}

func TestAuthoritativeSearchProfileCatalogHistoryAndRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	domainID := graph.DomainID(uuid.New())
	base := (schemamodel.DomainSchema{ID: uuid.New(), DomainID: domainID, Name: "documents", Mode: schemamodel.SchemaModeStrict, Catalog: schemamodel.DomainCatalog{Revision: 1}}).Normalize()
	commitSchema(t, ctx, store, base, 0, 0, "profile-catalog-base", ChangeBatchInput{Kind: ChangeBatchKindGraph, Payload: []byte(`{"change":"schema.base"}`)})

	updated := cloneDomainSchema(base).Normalize()
	updated.Catalog.Revision = 2
	now := time.Date(2027, 4, 5, 6, 7, 8, 0, time.UTC)
	profileID := profilemodel.ProfileID(uuid.NewString())
	profile := profilemodel.Profile{ID: profileID, SpaceID: "space-a", DomainID: domainID.String(), Key: "knowledge", DisplayName: "Knowledge", Revision: 2, CreateTime: now, UpdateTime: now}
	profile.ETag, err = profilemodel.ProfileETag(profile)
	if err != nil {
		t.Fatal(err)
	}
	updated.Catalog.SearchProfiles[profileID] = profile
	updated.Catalog.SearchProfileIdempotency["principal\x00create"] = profilemodel.IdempotencyRecord{PrincipalID: "principal", Key: "create", RequestDigest: "request-digest", CommandID: "profile-catalog-update", CommittedRevision: 2, ResultKind: "SEARCH_PROFILE", ResultID: string(profileID)}
	changePayload, err := EncodeSearchProfileCatalogChangeBatch(SearchProfileCatalogChangeBatch{Version: 1, Operation: "CREATE_SEARCH_PROFILE", Revision: 2, ResultKind: "SEARCH_PROFILE", ResultID: string(profileID)})
	if err != nil {
		t.Fatal(err)
	}
	commitSchema(t, ctx, store, updated, 1, 1, "profile-catalog-update", ChangeBatchInput{Kind: ChangeBatchKindSearchProfileCatalog, Payload: changePayload})

	historical, revision, err := store.GetDomainSchemaAt(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 1 || len(historical.Catalog.SearchProfiles) != 0 {
		t.Fatalf("historical revision=%d profiles=%d", revision, len(historical.Catalog.SearchProfiles))
	}
	current, revision, err := store.GetDomainSchema(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 2 || current.Catalog.SearchProfiles[profileID].ETag != profile.ETag {
		t.Fatalf("current revision=%d profile=%+v", revision, current.Catalog.SearchProfiles[profileID])
	}
	snapshots, err := store.TransactionSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) != 2 || snapshots[1].Commit.Revision != 2 || snapshots[1].ChangeBatch.Kind != ChangeBatchKindSearchProfileCatalog || string(snapshots[1].ChangeBatch.Payload) != string(changePayload) {
		t.Fatalf("transaction snapshots=%#v", snapshots)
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
	if revision != 2 || current.Catalog.SearchProfiles[profileID].ETag != profile.ETag || current.Catalog.SearchProfileIdempotency["principal\x00create"].ResultID != string(profileID) {
		t.Fatalf("recovered profile catalog revision=%d catalog=%#v", revision, current.Catalog)
	}
}
