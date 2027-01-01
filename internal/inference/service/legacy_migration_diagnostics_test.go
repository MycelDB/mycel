package service

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLegacyInferenceMigrationSanitizedBlockerSummaryRedactsUnknownDetails(t *testing.T) {
	report := LegacyInferenceMigrationReport{Blockers: []LegacyInferenceMigrationBlocker{
		{ResourceType: "profile", ResourceID: "private-profile-id", Reason: "legacy profile aliases do not identify exact endpoint, model, preprocessing and output-contract versions"},
		{ResourceType: "endpoint", ResourceID: "private-endpoint-id", Reason: "legacy endpoint contract is not an exact replacement endpoint: raw endpoint detail"},
		{ResourceType: "model", ResourceID: "private-model-id", Reason: "unrecognized raw model detail"},
		{ResourceType: "unrecognized-private-type", ResourceID: "private-other-id", Reason: "raw private reason"},
	}}

	categories := report.SanitizedBlockerSummary()
	if len(categories) != 4 {
		t.Fatalf("categories=%+v; want four bounded categories", categories)
	}
	want := map[string]int{
		"profile/mutable_alias_mapping":         1,
		"endpoint/replacement_contract_invalid": 1,
		"model/other":                           1,
		"other/other":                           1,
	}
	for _, category := range categories {
		key := category.ResourceType + "/" + category.ReasonCode
		if want[key] != category.Count {
			t.Fatalf("category=%+v; want count %d for %s", category, want[key], key)
		}
		delete(want, key)
	}
	if len(want) != 0 {
		t.Fatalf("missing categories: %+v", want)
	}
	encoded, err := json.Marshal(categories)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"private-profile-id", "private-endpoint-id", "private-model-id", "private-other-id", "raw endpoint detail", "raw model detail", "raw private reason", "unrecognized-private-type"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("sanitized categories leaked %q: %s", forbidden, encoded)
		}
	}
}

func TestLegacyInferenceMigrationSanitizedSummaryRepeatsAcrossRestartWithoutWrites(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	module := newControlPlaneTestModule(t, dataDir)
	const profileCount = 2
	for i := 0; i < profileCount; i++ {
		spaceID := uuid.NewString()
		profileID := uuid.New()
		key := fmt.Sprintf("synthetic-profile-%02d", i)
		if _, err := module.UpsertDerivedProfile(ctx, spaceID, inference.Profile{
			ID: profileID, SpaceID: spaceID, Key: key, DisplayName: key,
			Operation: inference.OperationChat, Enabled: true,
		}); err != nil {
			t.Fatalf("seed synthetic profile %d: %v", i, err)
		}
	}
	modelID := uuid.New()
	if _, err := module.UpsertDerivedModel(ctx, inference.Model{
		ID: modelID, Key: "synthetic-ambiguous-embedding", DisplayName: "Synthetic ambiguous embedding",
		Kind: inference.ModelKindEmbedding, ProviderModelName: "synthetic-embedding",
		EmbeddingDims: 32, VectorSpace: "synthetic-space", Enabled: true,
	}); err != nil {
		t.Fatalf("seed synthetic embedding model: %v", err)
	}

	assertBlocked := func(label string, candidate *Module) {
		t.Helper()
		report, err := candidate.MigrateLegacyInferenceResources(ctx, nil)
		if status.Code(err) != codes.FailedPrecondition || len(report.Blockers) != profileCount+1 {
			t.Fatalf("%s: code=%s blocker_count=%d; want FAILED_PRECONDITION with %d blockers", label, status.Code(err), len(report.Blockers), profileCount+1)
		}
		if len(report.MigratedResourceIDs) != 0 {
			t.Fatalf("%s: blocked migration reported writes: %+v", label, report.MigratedResourceIDs)
		}
		for _, kind := range []inference.CatalogResourceKind{inference.CatalogResourceEndpoint, inference.CatalogResourceModel, inference.CatalogResourceCapability} {
			resources, listErr := candidate.ListInferenceCatalogResources(ctx, inference.ResourceScope{}, kind)
			if listErr != nil || len(resources) != 0 {
				t.Fatalf("%s: authoritative %s resources=%+v err=%v; want none", label, kind, resources, listErr)
			}
		}
		categories := report.SanitizedBlockerSummary()
		if len(categories) != 2 || categories[0].ResourceType != "model" || categories[0].ReasonCode != "embedding_contract_ambiguous" || categories[0].Count != 1 || categories[1].ResourceType != "profile" || categories[1].ReasonCode != "mutable_alias_mapping" || categories[1].Count != profileCount {
			t.Fatalf("%s: sanitized categories=%+v", label, categories)
		}
		revision, revisionErr := candidate.InferenceControlPlaneRevision(ctx)
		if revisionErr != nil || revision != 0 {
			t.Fatalf("%s: control-plane revision=%d err=%v; want no migration writes", label, revision, revisionErr)
		}
	}

	assertBlocked("first attempt", module)
	assertBlocked("repeat attempt", module)
	assertBlocked("restart with persisted legacy data", newControlPlaneTestModule(t, dataDir))
}
