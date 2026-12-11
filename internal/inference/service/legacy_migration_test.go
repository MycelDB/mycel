package service

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLegacyInferenceMigrationCreatesDeterministicVersionOneResourcesAndReplays(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	module := newControlPlaneTestModule(t, dataDir)
	endpointID := uuid.MustParse("00000000-0000-4000-8000-000000000101")
	modelID := uuid.MustParse("00000000-0000-4000-8000-000000000102")
	capabilityID := uuid.MustParse("00000000-0000-4000-8000-000000000103")
	if _, err := module.UpsertDerivedEndpoint(ctx, inference.Endpoint{ID: endpointID, Key: "legacy-endpoint", DisplayName: "Legacy endpoint", ConnectorType: inference.ConnectorOpenAICompatible, BaseURL: "https://legacy.example.test/v1", NetworkClass: inference.NetworkClassPublicInternet, PrivacyClass: inference.PrivacyClassThirdParty, AuthTypes: []inference.CredentialAuthType{inference.CredentialAuthBearer}, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := module.UpsertDerivedModel(ctx, inference.Model{ID: modelID, Key: "legacy-model", DisplayName: "Legacy model", Kind: inference.ModelKindGenerative, ProviderModelName: "legacy-chat", InputModalities: []string{"text"}, OutputModalities: []string{"text"}, ContextTokens: 1_000, MaxOutputTokens: 100, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := module.UpsertDerivedCapability(ctx, inference.Capability{ID: capabilityID, Key: "legacy-capability", EndpointID: endpointID, ModelID: modelID, Operation: inference.OperationChat, BatchingMode: inference.BatchingModeSingle, MaxBatchItems: 1, MaxInputTokens: 100, MaxOutputTokens: 50, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	report, err := module.MigrateLegacyInferenceResources(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Blockers) != 0 || len(report.MigratedResourceIDs) != 3 {
		t.Fatalf("migration report=%+v", report)
	}
	for _, id := range []string{endpointID.String(), modelID.String(), capabilityID.String()} {
		kind := inference.CatalogResourceEndpoint
		switch id {
		case modelID.String():
			kind = inference.CatalogResourceModel
		case capabilityID.String():
			kind = inference.CatalogResourceCapability
		}
		resource, err := module.GetInferenceCatalogResource(ctx, inference.ResourceScope{}, kind, id)
		if err != nil {
			t.Fatal(err)
		}
		if resource.ActiveVersionID != legacyInferenceVersionID(id) || resource.Labels["migration_source"] != legacyInferenceMigrationVersion {
			t.Fatalf("migrated resource=%+v", resource)
		}
		version, err := module.GetInferenceCatalogVersion(ctx, inference.ResourceScope{}, resource.ActiveVersionID)
		if err != nil || version.Version != 1 {
			t.Fatalf("migrated version=%+v err=%v", version, err)
		}
	}
	revision, err := module.InferenceControlPlaneRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := module.MigrateLegacyInferenceResources(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	replayedRevision, err := module.InferenceControlPlaneRevision(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(replayed.MigratedResourceIDs) != 0 || len(replayed.ExistingResourceIDs) != 3 || replayedRevision != revision {
		t.Fatalf("replayed report=%+v revision=%d, want %d", replayed, replayedRevision, revision)
	}

	restarted := newControlPlaneTestModule(t, dataDir)
	restartReport, err := restarted.MigrateLegacyInferenceResources(ctx, nil)
	if err != nil || len(restartReport.ExistingResourceIDs) != 3 {
		t.Fatalf("restart migration report=%+v err=%v", restartReport, err)
	}
	if got, err := restarted.InferenceControlPlaneRevision(ctx); err != nil || got != revision {
		t.Fatalf("restart revision=%d err=%v, want %d", got, err, revision)
	}
}

func TestLegacyInferenceMigrationAutoDiscoversSpaceScopedAliasBlockers(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	spaceID := uuid.NewString()
	profileID := uuid.New()
	if _, err := module.UpsertDerivedProfile(ctx, spaceID, inference.Profile{ID: profileID, SpaceID: spaceID, Key: "legacy-profile", DisplayName: "Legacy profile", Operation: inference.OperationChat, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	report, err := module.MigrateLegacyInferenceResources(ctx, nil)
	if status.Code(err) != codes.FailedPrecondition || len(report.Blockers) != 1 || report.Blockers[0].ResourceType != "profile" || report.Blockers[0].ResourceID != profileID.String() {
		t.Fatalf("space blocker report=%+v err=%v", report, err)
	}
	if report.LegacyCounts["profiles"] != 1 {
		t.Fatalf("profile inventory=%+v", report.LegacyCounts)
	}
}

func TestLegacyInferenceMigrationBlocksSecretsAndCredentialsWithoutPartialWrites(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	endpoint, err := module.GlobalManager().UpsertEndpoint(ctx, inference.Endpoint{
		Key:           "legacy-secret-endpoint",
		ConnectorType: inference.ConnectorOpenAICompatible,
		NetworkClass:  inference.NetworkClassPublicInternet,
		PrivacyClass:  inference.PrivacyClassThirdParty,
		Operations:    []inference.Operation{inference.OperationChat},
		Enabled:       true,
	})
	if err != nil {
		t.Fatal(err)
	}
	secret, err := module.GlobalManager().UpsertSecret(ctx, inference.Secret{
		OwnerType:    inference.CredentialOwnerSystem,
		OwnerID:      "system",
		Kind:         "inline_encrypted",
		Ciphertext:   &inference.EncryptedSecretPayload{Algorithm: "MYCEL-ENVELOPE-V1", CipherB64: "cipher"},
		SecretSuffix: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	credential, err := module.GlobalManager().UpsertCredential(ctx, inference.Credential{
		Key:        "legacy-secret-credential",
		EndpointID: endpoint.ID,
		OwnerType:  inference.CredentialOwnerSystem,
		OwnerID:    "system",
		AuthType:   inference.CredentialAuthAPIKey,
		SecretID:   secret.ID,
		Status:     inference.CredentialStatusActive,
	})
	if err != nil {
		t.Fatal(err)
	}
	report, err := module.MigrateLegacyInferenceResources(ctx, nil)
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("secret migration code=%v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	blockers := map[string]string{}
	for _, blocker := range report.Blockers {
		blockers[blocker.ResourceType] = blocker.ResourceID
	}
	if blockers["secret"] != secret.ID.String() || blockers["credential"] != credential.ID.String() {
		t.Fatalf("secret migration blockers=%+v", report.Blockers)
	}
	if revision, revisionErr := module.InferenceControlPlaneRevision(ctx); revisionErr != nil || revision != 0 {
		t.Fatalf("partial secret migration revision=%d err=%v", revision, revisionErr)
	}
}

func TestLegacyInferenceMigrationFailsClosedBeforePartialWrites(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	endpointID := uuid.MustParse("00000000-0000-4000-8000-000000000201")
	modelID := uuid.MustParse("00000000-0000-4000-8000-000000000202")
	if _, err := module.UpsertDerivedEndpoint(ctx, inference.Endpoint{ID: endpointID, Key: "migratable-endpoint", DisplayName: "Migratable endpoint", ConnectorType: inference.ConnectorOpenAICompatible, BaseURL: "https://legacy.example.test/v1", NetworkClass: inference.NetworkClassPublicInternet, PrivacyClass: inference.PrivacyClassThirdParty, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := module.UpsertDerivedModel(ctx, inference.Model{ID: modelID, Key: "ambiguous-embedding-model", DisplayName: "Ambiguous embedding model", Kind: inference.ModelKindEmbedding, ProviderModelName: "legacy-embedding", EmbeddingDims: 384, VectorSpace: "legacy-space", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	report, err := module.MigrateLegacyInferenceResources(ctx, nil)
	if status.Code(err) != codes.FailedPrecondition || len(report.Blockers) != 1 || report.Blockers[0].ResourceType != "model" || report.Blockers[0].ResourceID != modelID.String() || !strings.Contains(report.Blockers[0].Reason, "embedding type") {
		t.Fatalf("blocked report=%+v err=%v", report, err)
	}
	if revision, revisionErr := module.InferenceControlPlaneRevision(ctx); revisionErr != nil || revision != 0 {
		t.Fatalf("partial migration revision=%d err=%v", revision, revisionErr)
	}
	resources, err := module.ListInferenceCatalogResources(ctx, inference.ResourceScope{}, inference.CatalogResourceEndpoint)
	if err != nil || len(resources) != 0 {
		t.Fatalf("partial endpoint resources=%+v err=%v", resources, err)
	}
}
