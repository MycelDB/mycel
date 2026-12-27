package semantic

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/graph/model"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

func mustCreateEmbeddingProfile(t *testing.T, mgr SpaceManager, spaceID domainspace.SpaceID, key string) domainsemantic.IntelligenceProfile {
	t.Helper()
	profile, err := mgr.UpsertIntelligenceProfile(context.Background(), domainsemantic.IntelligenceProfile{
		SpaceID:   spaceID,
		Key:       key,
		Operation: domainsemantic.OperationEmbeddings,
		Enabled:   true,
	})
	if err != nil {
		t.Fatalf("create intelligence profile %q: %v", key, err)
	}
	return profile
}

func TestGlobalManagerInitCreatesFilesAndDefaultVectorStore(t *testing.T) {
	ctx := context.Background()
	metaDir := t.TempDir()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, metaDir); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	for _, path := range []string{
		filepath.Join(metaDir, inferenceDirName, packagesFileName),
		filepath.Join(metaDir, inferenceDirName, modelEndpointsFileName),
		filepath.Join(metaDir, inferenceDirName, modelsFileName),
		filepath.Join(metaDir, inferenceDirName, modelEndpointCapsFileName),
		filepath.Join(metaDir, inferenceDirName, vectorStoresFileName),
		filepath.Join(metaDir, secretsDirName, secretsFileName),
		filepath.Join(metaDir, credentialsDirName, credentialsFileName),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected %s to exist: %v", path, err)
		}
	}

	first, err := mgr.EnsureDefaultVectorStore(ctx)
	if err != nil {
		t.Fatalf("ensure default vector store failed: %v", err)
	}
	if first.ID != defaultVectorStoreID || first.Key != defaultVectorStoreKey || first.Type != domainsemantic.VectorStoreMycelFile || first.PrivacyClass != domainsemantic.PrivacyClassLocalOnly || !first.Enabled {
		t.Fatalf("unexpected default vector store: %+v", first)
	}
	second, err := mgr.EnsureDefaultVectorStore(ctx)
	if err != nil {
		t.Fatalf("second ensure default vector store failed: %v", err)
	}
	if second.ID != first.ID {
		t.Fatalf("default vector store should be idempotent: first=%s second=%s", first.ID, second.ID)
	}
	stores, err := mgr.ListVectorStores(ctx)
	if err != nil {
		t.Fatalf("list vector stores failed: %v", err)
	}
	if len(stores) != 1 {
		t.Fatalf("expected one vector store, got %+v", stores)
	}

	reloaded := NewGlobalManager()
	if err := reloaded.Init(ctx, metaDir); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	reloadedStores, err := reloaded.ListVectorStores(ctx)
	if err != nil {
		t.Fatalf("list reloaded vector stores failed: %v", err)
	}
	if len(reloadedStores) != 1 || reloadedStores[0].ID != first.ID {
		t.Fatalf("unexpected reloaded stores: %+v", reloadedStores)
	}
}

func TestGlobalManagerMigratesLegacyDefaultVectorStoreID(t *testing.T) {
	ctx := context.Background()
	metaDir := t.TempDir()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, metaDir); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	legacyID := domainsemantic.VectorStoreID(uuid.New())
	legacy, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{ID: legacyID, Key: defaultVectorStoreKey, Name: defaultVectorStoreName, Type: domainsemantic.VectorStoreMycelFile, Config: map[string]any{}, PrivacyClass: domainsemantic.PrivacyClassLocalOnly, Enabled: true})
	if err != nil {
		t.Fatalf("create legacy default vector store: %v", err)
	}
	if legacy.ID != legacyID {
		t.Fatalf("legacy setup ID=%s, want %s", legacy.ID, legacyID)
	}

	migrated, err := mgr.EnsureDefaultVectorStore(ctx)
	if err != nil {
		t.Fatalf("ensure default vector store: %v", err)
	}
	if migrated.ID != defaultVectorStoreID || migrated.Key != defaultVectorStoreKey {
		t.Fatalf("migrated default vector store = %+v", migrated)
	}
	stores, err := mgr.ListVectorStores(ctx)
	if err != nil {
		t.Fatalf("list vector stores: %v", err)
	}
	if len(stores) != 1 || stores[0].ID != defaultVectorStoreID {
		t.Fatalf("stored vector stores after migration = %+v", stores)
	}

	reloaded := NewGlobalManager()
	if err := reloaded.Init(ctx, metaDir); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	reloadedStores, err := reloaded.ListVectorStores(ctx)
	if err != nil {
		t.Fatalf("list reloaded vector stores: %v", err)
	}
	if len(reloadedStores) != 1 || reloadedStores[0].ID != defaultVectorStoreID {
		t.Fatalf("reloaded vector stores after migration = %+v", reloadedStores)
	}
}

func TestGlobalManagerEnforcesVectorStoreIdentityAndNormalizedUniqueness(t *testing.T) {
	ctx := context.Background()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, t.TempDir()); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	created, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
		Key:          "  Search-Primary  ",
		Name:         "  Primary Search  ",
		Type:         domainsemantic.VectorStoreMycelFile,
		PrivacyClass: domainsemantic.PrivacyClassLocalOnly,
		Enabled:      true,
	})
	if err != nil {
		t.Fatalf("create vector store: %v", err)
	}
	if created.ID == uuid.Nil || created.Key != "search-primary" || created.Name != "Primary Search" {
		t.Fatalf("unexpected canonical vector store: %+v", created)
	}

	renamed, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
		ID:           created.ID,
		Key:          "SEARCH-PRIMARY",
		Name:         "Renamed Search",
		Type:         created.Type,
		PrivacyClass: created.PrivacyClass,
		Enabled:      true,
	})
	if err != nil {
		t.Fatalf("rename vector store: %v", err)
	}
	if renamed.ID != created.ID || renamed.CreatedAt != created.CreatedAt || renamed.Name != "Renamed Search" {
		t.Fatalf("rename changed identity: created=%+v renamed=%+v", created, renamed)
	}

	_, err = mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
		ID:           uuid.New(),
		Key:          "other-key",
		Name:         " renamed search ",
		Type:         created.Type,
		PrivacyClass: created.PrivacyClass,
	})
	var nameConflict *VectorStoreConflictError
	if !errors.As(err, &nameConflict) || nameConflict.Field != VectorStoreConflictName || nameConflict.Legacy {
		t.Fatalf("name collision error=%v, want non-legacy name conflict", err)
	}

	_, err = mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
		ID:           uuid.New(),
		Key:          " Search-Primary ",
		Name:         "Other name",
		Type:         created.Type,
		PrivacyClass: created.PrivacyClass,
	})
	var keyConflict *VectorStoreConflictError
	if !errors.As(err, &keyConflict) || keyConflict.Field != VectorStoreConflictKey || keyConflict.Legacy {
		t.Fatalf("key collision error=%v, want non-legacy key conflict", err)
	}

	byKey, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
		Key:          "search-primary",
		Name:         "Package Rename",
		Type:         created.Type,
		PrivacyClass: created.PrivacyClass,
	})
	if err != nil {
		t.Fatalf("package-compatible key update: %v", err)
	}
	if byKey.ID != created.ID || byKey.Name != "Package Rename" {
		t.Fatalf("key update did not preserve UUID: %+v", byKey)
	}

	_, err = mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{Key: "blank-name", Type: created.Type, PrivacyClass: created.PrivacyClass})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("blank name error=%v, want ErrInvalidInput", err)
	}
}

func TestGlobalManagerVectorStorePersistenceFailureDoesNotPublishMutation(t *testing.T) {
	ctx := context.Background()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, t.TempDir()); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	created, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{Key: "durable", Name: "Durable", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly})
	if err != nil {
		t.Fatalf("create vector store: %v", err)
	}
	injector := mgr.(CredentialLifecyclePersistenceFaultInjector)
	injector.SetCredentialLifecyclePersistenceFaultInjector(func(operation, path string) error {
		if operation == "write" && filepath.Base(path) == vectorStoresFileName {
			return errors.New("injected vector-store persistence failure")
		}
		return nil
	})
	created.Name = "Must not publish"
	if _, err := mgr.UpsertVectorStore(ctx, created); err == nil {
		t.Fatal("expected injected persistence failure")
	}
	stores, err := mgr.ListVectorStores(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, store := range stores {
		if store.ID == created.ID {
			found = true
			if store.Name != "Durable" {
				t.Fatalf("failed write changed visible state: %+v", store)
			}
		}
	}
	if !found {
		t.Fatalf("failed write removed vector store %s", created.ID)
	}
	if err := mgr.DeleteVectorStore(ctx, created.ID); err == nil {
		t.Fatal("expected injected delete persistence failure")
	}
	stores, err = mgr.ListVectorStores(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found = false
	for _, store := range stores {
		if store.ID == created.ID {
			found = true
		}
	}
	if !found {
		t.Fatalf("failed delete removed visible vector store %s", created.ID)
	}
}

func TestValidateVectorStoreCatalogRejectsRestoreAmbiguityAndBlankIdentity(t *testing.T) {
	first := domainsemantic.VectorStoreBackend{ID: uuid.New(), Key: "restore-primary", Name: "Restore primary"}
	second := domainsemantic.VectorStoreBackend{ID: uuid.New(), Key: " RESTORE-PRIMARY ", Name: "Restore secondary"}
	if err := ValidateVectorStoreCatalog([]domainsemantic.VectorStoreBackend{first, second}); err == nil {
		t.Fatal("expected duplicate normalized restore key rejection")
	}
	second.Key = "restore-secondary"
	second.Name = " restore PRIMARY "
	if err := ValidateVectorStoreCatalog([]domainsemantic.VectorStoreBackend{first, second}); err == nil {
		t.Fatal("expected duplicate normalized restore name rejection")
	}
	second.Name = "Restore secondary"
	second.ID = uuid.Nil
	if err := ValidateVectorStoreCatalog([]domainsemantic.VectorStoreBackend{first, second}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("blank restore identity error=%v, want invalid input", err)
	}
}

func TestGlobalManagerVectorStoreCollisionIsAtomicUnderConcurrency(t *testing.T) {
	ctx := context.Background()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, t.TempDir()); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	const writers = 12
	results := make(chan error, writers)
	for i := 0; i < writers; i++ {
		go func() {
			_, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{
				ID:           uuid.New(),
				Key:          "concurrent",
				Name:         "Concurrent Store",
				Type:         domainsemantic.VectorStoreMycelFile,
				PrivacyClass: domainsemantic.PrivacyClassLocalOnly,
			})
			results <- err
		}()
	}
	successes := 0
	for i := 0; i < writers; i++ {
		err := <-results
		if err == nil {
			successes++
			continue
		}
		var conflict *VectorStoreConflictError
		if !errors.As(err, &conflict) {
			t.Fatalf("concurrent error=%v, want vector-store conflict", err)
		}
	}
	if successes != 1 {
		t.Fatalf("successful concurrent creates=%d, want 1", successes)
	}
	stores, err := mgr.ListVectorStores(ctx)
	if err != nil || len(stores) != 1 {
		t.Fatalf("stored vector stores=%+v err=%v", stores, err)
	}
}

func TestGlobalManagerKeepsLegacyAmbiguousVectorStoresReadableAndRemediableByUUID(t *testing.T) {
	ctx := context.Background()
	metaDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(metaDir, inferenceDirName), 0o755); err != nil {
		t.Fatalf("create inference directory: %v", err)
	}
	firstID, secondID := uuid.New(), uuid.New()
	legacy := vectorStoresState{VectorStores: []domainsemantic.VectorStoreBackend{
		{ID: firstID, Key: "Duplicate", Name: "Duplicate Name", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly},
		{ID: secondID, Key: " duplicate ", Name: " duplicate name ", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly},
	}}
	encoded, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("marshal legacy catalog: %v", err)
	}
	if err := os.WriteFile(filepath.Join(metaDir, inferenceDirName, vectorStoresFileName), encoded, 0o600); err != nil {
		t.Fatalf("write legacy catalog: %v", err)
	}
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, metaDir); err != nil {
		t.Fatalf("legacy catalog must remain readable: %v", err)
	}
	stores, err := mgr.ListVectorStores(ctx)
	if err != nil || len(stores) != 2 {
		t.Fatalf("legacy catalog=%+v err=%v", stores, err)
	}
	_, err = mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{Key: "DUPLICATE", Name: "Package", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly})
	var conflict *VectorStoreConflictError
	if !errors.As(err, &conflict) || !conflict.Legacy || conflict.Field != VectorStoreConflictKey {
		t.Fatalf("ambiguous legacy key error=%v", err)
	}

	remediated, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{ID: secondID, Key: "second", Name: "Second Store", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly})
	if err != nil {
		t.Fatalf("UUID-directed remediation failed: %v", err)
	}
	if remediated.ID != secondID {
		t.Fatalf("remediation changed UUID: %+v", remediated)
	}
	updated, err := mgr.UpsertVectorStore(ctx, domainsemantic.VectorStoreBackend{Key: "duplicate", Name: "First Store", Type: domainsemantic.VectorStoreMycelFile, PrivacyClass: domainsemantic.PrivacyClassLocalOnly})
	if err != nil || updated.ID != firstID {
		t.Fatalf("unambiguous package update=%+v err=%v", updated, err)
	}
}

func TestGlobalManagerUpsertsDefinitions(t *testing.T) {
	ctx := context.Background()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, t.TempDir()); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	endpoint, err := mgr.UpsertModelEndpoint(ctx, domainsemantic.ModelEndpoint{
		Key:           "OpenAI-Public",
		Name:          "OpenAI Public",
		ConnectorType: domainsemantic.ConnectorOpenAICompatible,
		EndpointURL:   "https://api.openai.com/v1",
		NetworkClass:  domainsemantic.NetworkClassExternalHTTPS,
		PrivacyClass:  domainsemantic.PrivacyClassThirdParty,
		AuthModes:     []domainsemantic.AuthMode{domainsemantic.AuthModeAPIKey},
		Operations:    []domainsemantic.Operation{domainsemantic.OperationEmbeddings},
		Enabled:       true,
	})
	if err != nil {
		t.Fatalf("upsert endpoint failed: %v", err)
	}
	if endpoint.ID == uuid.Nil || endpoint.Key != "openai-public" {
		t.Fatalf("unexpected endpoint: %+v", endpoint)
	}
	model, err := mgr.UpsertModel(ctx, domainsemantic.InferenceModel{
		Key:              "OpenAI/Text-Embedding-3-Small",
		Kind:             domainsemantic.ModelKindEmbedding,
		ModelName:        "text-embedding-3-small",
		ConnectorTypes:   []domainsemantic.ConnectorType{domainsemantic.ConnectorOpenAICompatible},
		Dimensions:       1536,
		InputModalities:  []string{"text"},
		OutputModalities: []string{"embedding"},
		VectorSpaceKey:   "openai/text-embedding-3-small",
	})
	if err != nil {
		t.Fatalf("upsert model failed: %v", err)
	}
	capability, err := mgr.UpsertModelEndpointCapability(ctx, domainsemantic.ModelEndpointCapability{
		ModelEndpointID: endpoint.ID,
		ModelID:         model.ID,
		Operation:       domainsemantic.OperationEmbeddings,
		Enabled:         true,
	})
	if err != nil {
		t.Fatalf("upsert capability failed: %v", err)
	}
	if capability.ID == uuid.Nil {
		t.Fatalf("expected capability id")
	}
	secret, err := mgr.UpsertSecret(ctx, domainsemantic.Secret{
		OwnerType:    domainsemantic.CredentialOwnerUser,
		OwnerID:      uuid.NewString(),
		Kind:         domainsemantic.SecretKindInlineEncrypted,
		Ciphertext:   &domainsemantic.EncryptedSecretPayload{Algorithm: "MYCEL-ENVELOPE-V1", CipherB64: "cipher"},
		SecretSuffix: "enai",
	})
	if err != nil {
		t.Fatalf("upsert secret failed: %v", err)
	}
	credential, err := mgr.UpsertCredential(ctx, domainsemantic.InferenceCredential{
		Key:             "Martin-OpenAI",
		Name:            "Martin OpenAI",
		ModelEndpointID: endpoint.ID,
		OwnerType:       domainsemantic.CredentialOwnerUser,
		OwnerID:         uuid.NewString(),
		AuthType:        domainsemantic.AuthModeAPIKey,
		SecretRef:       secret.ID,
		Status:          domainsemantic.CredentialStatusActive,
	})
	if err != nil {
		t.Fatalf("upsert credential failed: %v", err)
	}
	if credential.ID == uuid.Nil || credential.Key != "martin-openai" {
		t.Fatalf("unexpected credential: %+v", credential)
	}
	pkg, err := mgr.UpsertPackage(ctx, domainsemantic.InferencePackage{Name: "Standard-OpenAI", Version: "2026.06"})
	if err != nil {
		t.Fatalf("upsert package failed: %v", err)
	}
	pkgAgain, err := mgr.UpsertPackage(ctx, domainsemantic.InferencePackage{Name: "standard-openai", Version: "2026.06", Source: "file://package.yaml"})
	if err != nil {
		t.Fatalf("second package upsert failed: %v", err)
	}
	if pkgAgain.ID != pkg.ID {
		t.Fatalf("package upsert should be idempotent by name/version")
	}
	models, err := mgr.ListModels(ctx)
	if err != nil || len(models) != 1 {
		t.Fatalf("unexpected models: models=%+v err=%v", models, err)
	}
	credentials, err := mgr.ListCredentials(ctx)
	if err != nil || len(credentials) != 1 {
		t.Fatalf("unexpected credentials: credentials=%+v err=%v", credentials, err)
	}
}

func TestGlobalManagerRejectsEmbeddingModelWithoutVectorSpace(t *testing.T) {
	ctx := context.Background()
	mgr := NewGlobalManager()
	if err := mgr.Init(ctx, t.TempDir()); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	_, err := mgr.UpsertModel(ctx, domainsemantic.InferenceModel{Key: "bad", Kind: domainsemantic.ModelKindEmbedding, Dimensions: 1536})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected invalid input, got %v", err)
	}
}

func TestSpaceManagerUpsertsScopedSemanticResources(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	modelEndpointID := domainsemantic.ModelEndpointID(uuid.New())
	modelID := domainsemantic.InferenceModelID(uuid.New())
	vectorStoreID := domainsemantic.VectorStoreID(uuid.New())
	credentialID := domainsemantic.InferenceCredentialID(uuid.New())

	location := t.TempDir()
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	for _, path := range []string{
		filepath.Join(location, semanticIndexesFileName),
		filepath.Join(location, intelligenceProfilesFileName),
		filepath.Join(location, credentialGrantsFileName),
		filepath.Join(location, inferencePoliciesFileName),
	} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected %s to exist: %v", path, err)
		}
	}
	index, err := mgr.UpsertSemanticIndex(ctx, domainsemantic.SemanticIndex{
		SpaceID:         spaceID,
		DomainID:        domainID,
		Key:             "Notes-Search",
		Name:            "Notes Search",
		Purpose:         domainsemantic.SemanticIndexPurposeSearch,
		SourcePolicy:    domainsemantic.SemanticSourcePolicy{Extraction: domainsemantic.SourceExtractionSubtree, RecordTypes: []string{"logseq.page"}},
		ModelEndpointID: modelEndpointID,
		ModelID:         modelID,
		VectorStoreID:   vectorStoreID,
		Enabled:         true,
	})
	if err != nil {
		t.Fatalf("upsert index failed: %v", err)
	}
	if index.ID == uuid.Nil || index.Key != "notes-search" {
		t.Fatalf("unexpected index: %+v", index)
	}
	profile, err := mgr.UpsertIntelligenceProfile(ctx, domainsemantic.IntelligenceProfile{
		SpaceID:   spaceID,
		Key:       "Notes-Embeddings",
		Operation: domainsemantic.OperationEmbeddings,
		Purpose:   "semantic_search",
		DomainIDs: []string{domainID.String()},
		Enabled:   true,
	})
	if err != nil {
		t.Fatalf("upsert intelligence profile failed: %v", err)
	}
	if profile.ID == uuid.Nil || profile.Key != "notes-embeddings" || profile.CreatedAt.IsZero() || profile.UpdatedAt.IsZero() {
		t.Fatalf("unexpected profile: %+v", profile)
	}
	retried, err := mgr.UpsertIntelligenceProfile(ctx, domainsemantic.IntelligenceProfile{SpaceID: spaceID, Key: "notes-embeddings", Operation: domainsemantic.OperationEmbeddings, Enabled: true})
	if err != nil {
		t.Fatalf("retry intelligence profile failed: %v", err)
	}
	if retried.ID != profile.ID || retried.CreatedAt != profile.CreatedAt {
		t.Fatalf("profile retry did not preserve identity: first=%+v retried=%+v", profile, retried)
	}
	grant, err := mgr.UpsertCredentialGrant(ctx, domainsemantic.CredentialGrant{
		CredentialID:       credentialID,
		Scope:              domainsemantic.ProcessingScope{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: index.ID},
		Operations:         []domainsemantic.Operation{domainsemantic.OperationEmbeddings},
		AllowBackgroundUse: true,
	})
	if err != nil {
		t.Fatalf("upsert grant failed: %v", err)
	}
	if grant.ID == uuid.Nil {
		t.Fatalf("expected grant id")
	}
	policy, err := mgr.UpsertInferencePolicy(ctx, domainsemantic.InferencePolicy{
		Scope:      domainsemantic.ProcessingScope{SpaceID: spaceID, DomainID: domainID},
		Effect:     domainsemantic.PolicyEffectAllow,
		Operations: []domainsemantic.Operation{domainsemantic.OperationEmbeddings},
	})
	if err != nil {
		t.Fatalf("upsert policy failed: %v", err)
	}
	if policy.ID == uuid.Nil {
		t.Fatalf("expected policy id")
	}

	reloaded := NewSpaceManager()
	if err := reloaded.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	indexes, err := reloaded.ListSemanticIndexes(ctx)
	if err != nil || len(indexes) != 1 || indexes[0].ID != index.ID {
		t.Fatalf("unexpected reloaded indexes: indexes=%+v err=%v", indexes, err)
	}
	profiles, err := reloaded.ListIntelligenceProfiles(ctx)
	if err != nil || len(profiles) != 1 || profiles[0].ID != profile.ID {
		t.Fatalf("unexpected reloaded profiles: profiles=%+v err=%v", profiles, err)
	}
	if err := reloaded.DeleteIntelligenceProfile(ctx, profile.ID); err != nil {
		t.Fatalf("delete profile failed: %v", err)
	}
	profiles, err = reloaded.ListIntelligenceProfiles(ctx)
	if err != nil || len(profiles) != 0 {
		t.Fatalf("unexpected profiles after delete: profiles=%+v err=%v", profiles, err)
	}
}

func TestSpaceManagerSemanticRuleProfileDependenciesAreAtomic(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	manager := NewSpaceManager()
	if err := manager.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatal(err)
	}
	profile, err := manager.UpsertIntelligenceProfile(ctx, domainsemantic.IntelligenceProfile{SpaceID: spaceID, Key: "embeddings", Operation: domainsemantic.OperationEmbeddings, DomainIDs: []string{domainID.String()}, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	rule := domainsemantic.SemanticGenerationRule{SpaceID: spaceID, DomainID: domainID, Key: "documents", Enabled: true, Selector: domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}}, Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfileID: profile.ID, VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}}}
	created, err := manager.UpsertSemanticRule(ctx, rule)
	if err != nil {
		t.Fatalf("create valid rule: %v", err)
	}
	missing := rule
	missing.Key = "missing-profile"
	missing.Embeddings = append([]domainsemantic.SemanticEmbeddingBinding(nil), rule.Embeddings...)
	missing.Embeddings[0].IntelligenceProfileID = domainsemantic.IntelligenceProfileID(uuid.New())
	if _, err := manager.UpsertSemanticRule(ctx, missing); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing profile error=%v, want ErrConflict", err)
	}
	rules, err := manager.ListSemanticRules(ctx)
	if err != nil || len(rules) != 1 || rules[0].ID != created.ID {
		t.Fatalf("missing-profile mutation was persisted: rules=%+v err=%v", rules, err)
	}
	disabled := profile
	disabled.Enabled = false
	if _, err := manager.UpsertIntelligenceProfile(ctx, disabled); !errors.Is(err, ErrConflict) {
		t.Fatalf("disable referenced profile error=%v, want ErrConflict", err)
	}
	profiles, err := manager.ListIntelligenceProfiles(ctx)
	if err != nil || len(profiles) != 1 || !profiles[0].Enabled {
		t.Fatalf("disabled profile mutation was persisted: profiles=%+v err=%v", profiles, err)
	}
	if err := manager.DeleteIntelligenceProfile(ctx, profile.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("delete referenced profile error=%v, want ErrConflict", err)
	}
	profiles, err = manager.ListIntelligenceProfiles(ctx)
	if err != nil || len(profiles) != 1 || profiles[0].ID != profile.ID {
		t.Fatalf("referenced profile was deleted: profiles=%+v err=%v", profiles, err)
	}
	wrongDomain := profile
	wrongDomain.DomainIDs = []string{uuid.NewString()}
	if _, err := manager.UpsertIntelligenceProfile(ctx, wrongDomain); !errors.Is(err, ErrConflict) {
		t.Fatalf("domain narrowing error=%v, want ErrConflict", err)
	}
}

func TestSpaceManagerNormalizesLegacySearchPurpose(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	index, err := mgr.UpsertSemanticIndex(ctx, domainsemantic.SemanticIndex{
		SpaceID:         spaceID,
		DomainID:        domainID,
		Key:             "notes-search",
		Name:            "Notes Search",
		Purpose:         domainsemantic.SemanticIndexPurpose("search"),
		SourcePolicy:    domainsemantic.SemanticSourcePolicy{Extraction: domainsemantic.SourceExtractionSubtree},
		ModelEndpointID: domainsemantic.ModelEndpointID(uuid.New()),
		ModelID:         domainsemantic.InferenceModelID(uuid.New()),
		VectorStoreID:   domainsemantic.VectorStoreID(uuid.New()),
		Enabled:         true,
	})
	if err != nil {
		t.Fatalf("upsert index failed: %v", err)
	}
	if index.Purpose != domainsemantic.SemanticIndexPurposeSearch {
		t.Fatalf("expected canonical search purpose, got %q", index.Purpose)
	}
}

func TestMaintenanceManagerPersistsDirtyEventsAndWork(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	location := t.TempDir()
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	txnID := uuid.New()
	event := domainsemantic.GraphDirtyEvent{TxnID: txnID, GraphRevision: 7, SpaceID: spaceID, DomainIDs: []graph.DomainID{domainID}, CreatedNodeIDs: []graph.NodeID{nodeID}}
	first, err := mgr.AppendGraphDirtyEvent(ctx, event)
	if err != nil {
		t.Fatalf("append event failed: %v", err)
	}
	second, err := mgr.AppendGraphDirtyEvent(ctx, event)
	if err != nil {
		t.Fatalf("append duplicate failed: %v", err)
	}
	if first.ID != second.ID {
		t.Fatalf("expected idempotent append, first=%s second=%s", first.ID, second.ID)
	}
	checkpoint := MaintenanceCheckpoint{Consumer: "analyzer", SpaceID: spaceID, LastGraphRevision: 7, LastGraphDirtyEventID: first.ID}
	if err := mgr.SaveCheckpoint(ctx, checkpoint); err != nil {
		t.Fatalf("save checkpoint failed: %v", err)
	}
	item, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, SourceTxnIDs: []uuid.UUID{txnID}, FirstGraphRevision: 7, LastGraphRevision: 7})
	if err != nil {
		t.Fatalf("upsert work failed: %v", err)
	}
	if item.ID == uuid.Nil || item.Status != domainsemantic.SemanticDirtyWorkStatusPending || item.Action != domainsemantic.SemanticDirtyWorkActionRefresh {
		t.Fatalf("unexpected item defaults: %+v", item)
	}
	now := time.Now().UTC()
	claimed, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker-1"})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim work: claimed=%+v err=%v", claimed, err)
	}
	if claimed[0].Status != domainsemantic.SemanticDirtyWorkStatusRunning || claimed[0].ClaimedBy != "worker-1" || claimed[0].ClaimedUntil == nil || claimed[0].Attempts != 1 {
		t.Fatalf("unexpected claim: %+v", claimed[0])
	}
	if err := mgr.CompleteWork(ctx, item.ID, WorkResult{CompletedAt: now.Add(time.Second)}); err != nil {
		t.Fatalf("complete work: %v", err)
	}

	retryNodeID := graph.NodeID(uuid.New())
	retryItem, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: retryNodeID})
	if err != nil {
		t.Fatalf("upsert retry work failed: %v", err)
	}
	if _, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker-2"}); err != nil {
		t.Fatalf("claim retry work: %v", err)
	}
	nextRun := now.Add(time.Hour)
	if err := mgr.FailWork(ctx, retryItem.ID, WorkFailure{FailedAt: now.Add(2 * time.Second), Category: "rate_limited", Message: "slow down", Retryable: true, NextRunAt: &nextRun}); err != nil {
		t.Fatalf("fail retry work: %v", err)
	}

	reloaded := NewMaintenanceManager()
	if err := reloaded.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	events, err := reloaded.ListGraphDirtyEvents(ctx)
	if err != nil || len(events) != 1 || events[0].TxnID != txnID {
		t.Fatalf("unexpected events: %+v err=%v", events, err)
	}
	gotCheckpoint, err := reloaded.GetCheckpoint(ctx, "analyzer")
	if err != nil || gotCheckpoint.LastGraphRevision != 7 || gotCheckpoint.LastGraphDirtyEventID != first.ID {
		t.Fatalf("unexpected checkpoint: %+v err=%v", gotCheckpoint, err)
	}
	items, err := reloaded.ListDirtyWorkItems(ctx)
	if err != nil || len(items) != 2 {
		t.Fatalf("unexpected items: %+v err=%v", items, err)
	}
	byID := map[uuid.UUID]domainsemantic.SemanticDirtyWorkItem{}
	for _, item := range items {
		byID[item.ID] = item
	}
	if byID[item.ID].Status != domainsemantic.SemanticDirtyWorkStatusComplete || byID[item.ID].CompletedAt == nil {
		t.Fatalf("completed item not persisted: %+v", byID[item.ID])
	}
	if byID[retryItem.ID].Status != domainsemantic.SemanticDirtyWorkStatusPending || byID[retryItem.ID].EarliestRunAt == nil || byID[retryItem.ID].LastErrorCategory != "rate_limited" {
		t.Fatalf("retry item not persisted: %+v", byID[retryItem.ID])
	}

	if err := os.Remove(filepath.Join(location, workStateDirName, workStateFileName)); err != nil {
		t.Fatalf("remove materialized state: %v", err)
	}
	rebuilt := NewMaintenanceManager()
	if err := rebuilt.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("rebuild failed: %v", err)
	}
	rebuiltItems, err := rebuilt.ListDirtyWorkItems(ctx)
	if err != nil || len(rebuiltItems) != 2 {
		t.Fatalf("unexpected rebuilt items: %+v err=%v", rebuiltItems, err)
	}
}

func TestMaintenanceManagerLoadedIndexesAvoidDuplicateDirtyRecords(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	location := t.TempDir()
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	txnID := uuid.New()
	event := domainsemantic.GraphDirtyEvent{TxnID: txnID, GraphRevision: 11, SpaceID: spaceID}
	first, err := mgr.AppendGraphDirtyEvent(ctx, event)
	if err != nil {
		t.Fatalf("append first event failed: %v", err)
	}
	second, err := mgr.AppendGraphDirtyEvent(ctx, event)
	if err != nil {
		t.Fatalf("append duplicate event failed: %v", err)
	}
	if first.ID != second.ID {
		t.Fatalf("duplicate append returned different event: first=%s second=%s", first.ID, second.ID)
	}
	records, err := readGraphDirtyEvents(filepath.Join(location, graphDirtyEventsDirName, graphDirtyEventsFileName))
	if err != nil {
		t.Fatalf("read dirty records failed: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("dirty event file has %d records, want 1", len(records))
	}

	reloaded := NewMaintenanceManager()
	if err := reloaded.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	third, err := reloaded.AppendGraphDirtyEvent(ctx, event)
	if err != nil {
		t.Fatalf("append duplicate after reload failed: %v", err)
	}
	if third.ID != first.ID {
		t.Fatalf("reload duplicate returned different event: got=%s want=%s", third.ID, first.ID)
	}
	records, err = readGraphDirtyEvents(filepath.Join(location, graphDirtyEventsDirName, graphDirtyEventsFileName))
	if err != nil {
		t.Fatalf("read dirty records after reload failed: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("dirty event file after reload has %d records, want 1", len(records))
	}
}

func TestMaintenanceManagerLoadedIndexesForCheckpointAndWorkUpsert(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	location := t.TempDir()
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	if err := mgr.SaveCheckpoint(ctx, MaintenanceCheckpoint{Consumer: "analyzer", SpaceID: spaceID, LastGraphRevision: 3}); err != nil {
		t.Fatalf("save checkpoint failed: %v", err)
	}
	if err := mgr.SaveCheckpoint(ctx, MaintenanceCheckpoint{Consumer: "analyzer", SpaceID: spaceID, LastGraphRevision: 9}); err != nil {
		t.Fatalf("update checkpoint failed: %v", err)
	}
	checkpoint, err := mgr.GetCheckpoint(ctx, "analyzer")
	if err != nil {
		t.Fatalf("get checkpoint failed: %v", err)
	}
	if checkpoint.LastGraphRevision != 9 {
		t.Fatalf("checkpoint revision = %d, want 9", checkpoint.LastGraphRevision)
	}
	firstTxn := uuid.New()
	secondTxn := uuid.New()
	first, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, SourceTxnIDs: []uuid.UUID{firstTxn}, FirstGraphRevision: 8, LastGraphRevision: 8})
	if err != nil {
		t.Fatalf("first work upsert failed: %v", err)
	}
	second, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, SourceTxnIDs: []uuid.UUID{secondTxn}, FirstGraphRevision: 5, LastGraphRevision: 12})
	if err != nil {
		t.Fatalf("second work upsert failed: %v", err)
	}
	if second.ID != first.ID {
		t.Fatalf("work item ID changed across keyed upsert: first=%s second=%s", first.ID, second.ID)
	}
	if second.Generation != first.Generation+1 {
		t.Fatalf("generation = %d, want %d", second.Generation, first.Generation+1)
	}
	if second.FirstGraphRevision != 5 || second.LastGraphRevision != 12 {
		t.Fatalf("unexpected graph revisions: %+v", second)
	}
	if len(second.SourceTxnIDs) != 2 {
		t.Fatalf("source txns = %v, want both txns", second.SourceTxnIDs)
	}

	reloaded := NewMaintenanceManager()
	if err := reloaded.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	checkpoint, err = reloaded.GetCheckpoint(ctx, "analyzer")
	if err != nil || checkpoint.LastGraphRevision != 9 {
		t.Fatalf("unexpected reloaded checkpoint: %+v err=%v", checkpoint, err)
	}
	third, err := reloaded.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, LastGraphRevision: 20})
	if err != nil {
		t.Fatalf("third work upsert failed: %v", err)
	}
	if third.ID != first.ID || third.Generation != second.Generation+1 {
		t.Fatalf("unexpected reloaded keyed upsert: %+v", third)
	}
	items, err := reloaded.ListDirtyWorkItems(ctx)
	if err != nil {
		t.Fatalf("list work failed: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("items length = %d, want 1", len(items))
	}
}

func TestMaintenanceManagerBatchUpsertDirtyWorkItemsReplaysAfterReload(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	firstNodeID := graph.NodeID(uuid.New())
	secondNodeID := graph.NodeID(uuid.New())
	firstTxn := uuid.New()
	secondTxn := uuid.New()
	location := t.TempDir()
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	batcher, ok := mgr.(interface {
		UpsertDirtyWorkItems(context.Context, []domainsemantic.SemanticDirtyWorkItem) ([]domainsemantic.SemanticDirtyWorkItem, error)
	})
	if !ok {
		t.Fatal("maintenance manager does not support batch upsert")
	}
	updated, err := batcher.UpsertDirtyWorkItems(ctx, []domainsemantic.SemanticDirtyWorkItem{
		{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: firstNodeID, SourceTxnIDs: []uuid.UUID{firstTxn}, FirstGraphRevision: 10, LastGraphRevision: 10},
		{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: secondNodeID, LastGraphRevision: 11},
		{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: firstNodeID, SourceTxnIDs: []uuid.UUID{secondTxn}, FirstGraphRevision: 5, LastGraphRevision: 12},
	})
	if err != nil {
		t.Fatalf("batch upsert failed: %v", err)
	}
	if len(updated) != 3 {
		t.Fatalf("updated length = %d, want 3", len(updated))
	}
	items, err := mgr.ListDirtyWorkItems(ctx)
	if err != nil {
		t.Fatalf("list work failed: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("items length = %d, want 2: %+v", len(items), items)
	}
	var first domainsemantic.SemanticDirtyWorkItem
	for _, item := range items {
		if item.TargetNodeID == firstNodeID {
			first = item
		}
	}
	if first.ID == uuid.Nil || first.Generation != 2 || first.FirstGraphRevision != 5 || first.LastGraphRevision != 12 || len(first.SourceTxnIDs) != 2 {
		t.Fatalf("first item not merged as expected: %+v", first)
	}
	raw, err := os.ReadFile(filepath.Join(location, workStateDirName, workEventsFileName))
	if err != nil {
		t.Fatalf("read work log failed: %v", err)
	}
	if !strings.Contains(string(raw), "upsert_batch") {
		t.Fatalf("work log did not contain upsert_batch: %s", raw)
	}
	reloaded := NewMaintenanceManager()
	if err := reloaded.Init(ctx, location, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	reloadedItems, err := reloaded.ListDirtyWorkItems(ctx)
	if err != nil {
		t.Fatalf("list reloaded work failed: %v", err)
	}
	if len(reloadedItems) != 2 {
		t.Fatalf("reloaded item length = %d, want 2: %+v", len(reloadedItems), reloadedItems)
	}
	for _, item := range reloadedItems {
		if item.TargetNodeID == firstNodeID && (item.ID != first.ID || item.Generation != first.Generation || len(item.SourceTxnIDs) != 2) {
			t.Fatalf("unexpected reloaded first item: %+v want %+v", item, first)
		}
	}
}

func TestMaintenanceManagerCompleteMissingWorkIsIdempotent(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	if err := mgr.CompleteWork(ctx, uuid.New(), WorkResult{CompletedAt: time.Now().UTC()}); err != nil {
		t.Fatalf("CompleteWork() error = %v, want nil", err)
	}
}

func TestMaintenanceManagerFailMissingWorkIsIdempotent(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	if err := mgr.FailWork(ctx, uuid.New(), WorkFailure{FailedAt: time.Now().UTC(), Category: "stale", Message: "missing"}); err != nil {
		t.Fatalf("FailWork() error = %v, want nil", err)
	}
}

func TestMaintenanceManagerStaleGenerationTerminalWorkIsIdempotent(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	now := time.Now().UTC()
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}

	first, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, EarliestRunAt: &now})
	if err != nil {
		t.Fatalf("upsert first work: %v", err)
	}
	claimed, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker-1"})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim first work: claimed=%+v err=%v", claimed, err)
	}
	later := now.Add(2 * time.Minute)
	updated, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, EarliestRunAt: &later})
	if err != nil {
		t.Fatalf("upsert updated work: %v", err)
	}
	if updated.ID != first.ID || updated.Generation <= claimed[0].Generation || updated.Status != domainsemantic.SemanticDirtyWorkStatusPending {
		t.Fatalf("unexpected updated work: first=%+v claimed=%+v updated=%+v", first, claimed[0], updated)
	}

	if err := mgr.CompleteWork(ctx, claimed[0].ID, WorkResult{Generation: claimed[0].Generation, CompletedAt: now.Add(time.Second)}); err != nil {
		t.Fatalf("stale CompleteWork() error = %v", err)
	}
	if err := mgr.FailWork(ctx, claimed[0].ID, WorkFailure{Generation: claimed[0].Generation, FailedAt: now.Add(time.Second), Category: "stale", Message: "old failure"}); err != nil {
		t.Fatalf("stale FailWork() error = %v", err)
	}
	items, err := mgr.ListDirtyWorkItems(ctx)
	if err != nil || len(items) != 1 {
		t.Fatalf("items=%+v err=%v", items, err)
	}
	if got := items[0]; got.Status != domainsemantic.SemanticDirtyWorkStatusPending || got.Generation != updated.Generation || got.CompletedAt != nil || got.FailedAt != nil || got.EarliestRunAt == nil || !got.EarliestRunAt.Equal(later) {
		t.Fatalf("newer pending work was not preserved: %+v", got)
	}
}

func TestMaintenanceManagerClaimReadyWorkRespectsEarliestRunAt(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	now := time.Now().UTC()
	notBefore := now.Add(time.Minute)
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	if _, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, EarliestRunAt: &notBefore}); err != nil {
		t.Fatalf("upsert work: %v", err)
	}

	claimed, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker"})
	if err != nil {
		t.Fatalf("claim before cooldown: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed before cooldown: %+v", claimed)
	}
	claimed, err = mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: notBefore, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker"})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim at cooldown: claimed=%+v err=%v", claimed, err)
	}
}

func TestMaintenanceManagerRepeatedUpsertPushesOutCooldown(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	now := time.Now().UTC()
	firstRun := now.Add(time.Minute)
	secondRun := now.Add(2 * time.Minute)
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	first, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, EarliestRunAt: &firstRun})
	if err != nil {
		t.Fatalf("first upsert: %v", err)
	}
	second, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticIndexID: indexID, TargetNodeID: nodeID, EarliestRunAt: &secondRun})
	if err != nil {
		t.Fatalf("second upsert: %v", err)
	}
	if second.ID != first.ID || second.Generation <= first.Generation || second.EarliestRunAt == nil || !second.EarliestRunAt.Equal(secondRun) {
		t.Fatalf("cooldown not pushed out: first=%+v second=%+v", first, second)
	}
	claimed, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: firstRun, Limit: 1, LeaseDuration: time.Minute, ClaimedBy: "worker"})
	if err != nil {
		t.Fatalf("claim at first cooldown: %v", err)
	}
	if len(claimed) != 0 {
		t.Fatalf("claimed at obsolete first cooldown: %+v", claimed)
	}
}

func TestMaintenanceManagerReclaimsExpiredLeases(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	nodeID := graph.NodeID(uuid.New())
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	item, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, SemanticIndexID: indexID, TargetNodeID: nodeID})
	if err != nil {
		t.Fatalf("upsert failed: %v", err)
	}
	now := time.Now().UTC()
	if _, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now, Limit: 1, LeaseDuration: time.Second, ClaimedBy: "first"}); err != nil {
		t.Fatalf("first claim failed: %v", err)
	}
	second, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now.Add(500 * time.Millisecond), Limit: 1, LeaseDuration: time.Second, ClaimedBy: "second"})
	if err != nil {
		t.Fatalf("second claim before expiry failed: %v", err)
	}
	if len(second) != 0 {
		t.Fatalf("expected no claim before lease expiry, got %+v", second)
	}
	reclaimed, err := mgr.ClaimReadyWork(ctx, ClaimReadyWorkInput{Now: now.Add(2 * time.Second), Limit: 1, LeaseDuration: time.Second, ClaimedBy: "second"})
	if err != nil || len(reclaimed) != 1 {
		t.Fatalf("reclaim after expiry: %+v err=%v", reclaimed, err)
	}
	if reclaimed[0].ID != item.ID || reclaimed[0].ClaimedBy != "second" || reclaimed[0].Attempts != 2 {
		t.Fatalf("unexpected reclaimed item: %+v", reclaimed[0])
	}
}

func TestSpaceManagerRejectsMismatchedSpaceScope(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	_, err := mgr.UpsertInferencePolicy(ctx, domainsemantic.InferencePolicy{
		Scope:  domainsemantic.ProcessingScope{SpaceID: domainspace.SpaceID(uuid.New())},
		Effect: domainsemantic.PolicyEffectAllow,
	})
	if !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected invalid input, got %v", err)
	}
}

func TestSpaceManagerSemanticRulesPersistAndNormalize(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	mgr := NewSpaceManager()
	dir := t.TempDir()
	if err := mgr.Init(ctx, dir, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	mustCreateEmbeddingProfile(t, mgr, spaceID, "embeddings-default")

	created, err := mgr.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID:     spaceID,
		DomainID:    domainID,
		Key:         " Journal Search ",
		DisplayName: "Journal Search",
		Enabled:     true,
		Selector:    domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Note"}},
		Embeddings: []domainsemantic.SemanticEmbeddingBinding{{
			Key:                 " Search ",
			Purpose:             "semantic_search",
			IntelligenceProfile: " embeddings-default ",
			VectorStoreID:       domainsemantic.VectorStoreID(uuid.New()),
			Enabled:             true,
		}},
	})
	if err != nil {
		t.Fatalf("UpsertSemanticRule() error = %v", err)
	}
	if created.Key != "journal search" || created.Embeddings[0].Key != "search" || created.Embeddings[0].IntelligenceProfile != "embeddings-default" {
		t.Fatalf("rule was not normalized: %+v", created)
	}
	if len(created.Trigger.Events) != 1 || created.Trigger.Events[0] != domainsemantic.DefaultSemanticTriggerEventChanged {
		t.Fatalf("default trigger = %+v", created.Trigger)
	}
	if !created.Storage.Searchable || created.Storage.PhysicalIndex != domainsemantic.SemanticPhysicalIndexExact {
		t.Fatalf("default storage = %+v", created.Storage)
	}
	if _, err := os.Stat(filepath.Join(dir, semanticRulesFileName)); err != nil {
		t.Fatalf("expected rules file: %v", err)
	}

	reloaded := NewSpaceManager()
	if err := reloaded.Init(ctx, dir, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	rules, err := reloaded.ListSemanticRules(ctx)
	if err != nil {
		t.Fatalf("ListSemanticRules() error = %v", err)
	}
	if len(rules) != 1 || rules[0].ID != created.ID {
		t.Fatalf("unexpected reloaded rules: %+v", rules)
	}

	updated, err := reloaded.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID:     spaceID,
		DomainID:    domainID,
		Key:         "journal search",
		DisplayName: "Updated",
		Enabled:     true,
		Selector:    rules[0].Selector,
		Embeddings:  rules[0].Embeddings,
	})
	if err != nil {
		t.Fatalf("key-based update failed: %v", err)
	}
	if updated.ID != created.ID || !updated.CreatedAt.Equal(created.CreatedAt) || updated.DisplayName != "Updated" {
		t.Fatalf("key-based update did not preserve identity: created=%+v updated=%+v", created, updated)
	}
}

func TestSpaceManagerSemanticRuleDisplayNamesAreUniqueWithinDomain(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	dir := t.TempDir()
	first := NewSpaceManager()
	if err := first.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	mustCreateEmbeddingProfile(t, first, spaceID, "profile")
	stale := NewSpaceManager()
	if err := stale.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	newRule := func(key, displayName string, domainID graph.DomainID) domainsemantic.SemanticGenerationRule {
		return domainsemantic.SemanticGenerationRule{
			SpaceID: spaceID, DomainID: domainID, Key: key, DisplayName: displayName, Enabled: true,
			Selector:   domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}},
			Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}},
		}
	}
	created, err := first.UpsertSemanticRule(ctx, newRule("first", "Journal Search", domainID))
	if err != nil {
		t.Fatal(err)
	}

	// A manager opened before the first write must reload while holding the
	// shared mutation lock rather than committing against stale catalog state.
	_, err = stale.UpsertSemanticRule(ctx, newRule("second", "  journal SEARCH  ", domainID))
	var conflict *SemanticRuleDisplayNameConflictError
	if !errors.As(err, &conflict) || conflict.NormalizedValue != "journal search" || len(conflict.ConflictingIDs) != 1 || conflict.ConflictingIDs[0] != created.ID {
		t.Fatalf("display-name collision error=%v conflict=%+v", err, conflict)
	}

	otherDomain, err := first.UpsertSemanticRule(ctx, newRule("other-domain", "JOURNAL SEARCH", graph.DomainID(uuid.New())))
	if err != nil {
		t.Fatalf("same name in another domain: %v", err)
	}
	if otherDomain.ID == created.ID {
		t.Fatal("cross-domain create reused rule identity")
	}

	created.DisplayName = " JOURNAL SEARCH "
	created.UpdatedAt = created.UpdatedAt.Add(time.Second)
	updated, err := first.UpsertSemanticRule(ctx, created)
	if err != nil {
		t.Fatalf("retain own normalized display name: %v", err)
	}
	if updated.DisplayName != "JOURNAL SEARCH" || updated.ID != created.ID {
		t.Fatalf("unexpected self-update: %+v", updated)
	}

	third, err := first.UpsertSemanticRule(ctx, newRule("third", "Third Rule", domainID))
	if err != nil {
		t.Fatal(err)
	}
	desired := third
	desired.DisplayName = "journal search"
	desired.UpdatedAt = third.UpdatedAt.Add(time.Second)
	if _, err := first.(SemanticRuleEnabledManager).SetSemanticRuleEnabled(ctx, third, desired); !errors.As(err, &conflict) {
		t.Fatalf("conditional rename collision error=%v, want display-name conflict", err)
	}
}

func TestSpaceManagerRejectsDuplicatePersistedSemanticRuleDisplayNames(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	dir := t.TempDir()
	state := semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{
		{ID: domainsemantic.SemanticRuleID(uuid.New()), SpaceID: spaceID, DomainID: domainID, Key: "first", DisplayName: "Duplicate"},
		{ID: domainsemantic.SemanticRuleID(uuid.New()), SpaceID: spaceID, DomainID: domainID, Key: "second", DisplayName: " duplicate "},
	}}
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, semanticRulesFileName), data, 0o600); err != nil {
		t.Fatal(err)
	}
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, dir, spaceID); !errors.Is(err, ErrConflict) {
		t.Fatalf("Init() error=%v, want ErrConflict", err)
	}
}

func TestSpaceManagerSetSemanticRuleEnabledIsConditionalAndIdempotent(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	dir := t.TempDir()
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	mustCreateEmbeddingProfile(t, mgr, spaceID, "profile")
	created, err := mgr.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID: spaceID, DomainID: graph.DomainID(uuid.New()), Key: "conditional-rule", Enabled: true,
		Selector:   domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}},
		Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	setter := mgr.(SemanticRuleEnabledManager)
	updatedAt := created.UpdatedAt.Add(time.Second)
	desired := created
	desired.Enabled = false
	desired.UpdatedAt = updatedAt
	updated, err := setter.SetSemanticRuleEnabled(ctx, created, desired)
	if err != nil {
		t.Fatalf("SetSemanticRuleEnabled() error = %v", err)
	}
	if updated.Enabled || !updated.UpdatedAt.Equal(updatedAt) || updated.ID != created.ID || !updated.CreatedAt.Equal(created.CreatedAt) {
		t.Fatalf("updated rule=%+v", updated)
	}
	if replayed, err := setter.SetSemanticRuleEnabled(ctx, created, desired); err != nil || replayed.Enabled || !replayed.UpdatedAt.Equal(updatedAt) {
		t.Fatalf("idempotent replay=%+v err=%v", replayed, err)
	}
	staleDesired := created
	staleDesired.UpdatedAt = updatedAt.Add(time.Second)
	if _, err := setter.SetSemanticRuleEnabled(ctx, created, staleDesired); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale conditional update error=%v, want ErrConflict", err)
	}
	missing := desired
	missing.ID = domainsemantic.SemanticRuleID(uuid.New())
	missing.UpdatedAt = updatedAt
	missingDesired := missing
	missingDesired.UpdatedAt = updatedAt.Add(time.Second)
	if _, err := setter.SetSemanticRuleEnabled(ctx, missing, missingDesired); !errors.Is(err, ErrNotFound) {
		t.Fatalf("replacement identity update error=%v, want ErrNotFound", err)
	}
	reopened := NewSpaceManager()
	if err := reopened.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	rules, err := reopened.ListSemanticRules(ctx)
	if err != nil || len(rules) != 1 || rules[0].Enabled || !rules[0].UpdatedAt.Equal(updatedAt) {
		t.Fatalf("reopened rules=%+v err=%v", rules, err)
	}
}

func TestSpaceManagerConditionalTransitionFinalizeAndDeleteRejectStaleRule(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatal(err)
	}
	mustCreateEmbeddingProfile(t, mgr, spaceID, "profile")
	created, err := mgr.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{SpaceID: spaceID, DomainID: graph.DomainID(uuid.New()), Key: "transition-cas", Enabled: true, Selector: domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}}, Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}}})
	if err != nil {
		t.Fatal(err)
	}
	setter := mgr.(SemanticRuleEnabledManager)
	staged := created
	staged.ProviderBudgetTransition = domainsemantic.SemanticProviderBudgetTransitionPrepare
	staged.ProviderBudgetTransitionID = "transition-a"
	staged.UpdatedAt = created.UpdatedAt.Add(time.Second)
	if _, err := setter.SetSemanticRuleEnabled(ctx, created, staged); err != nil {
		t.Fatalf("stage transition: %v", err)
	}
	finalized := staged
	finalized.ProviderBudgetTransition = ""
	finalized.ProviderBudgetTransitionID = ""
	finalized.UpdatedAt = staged.UpdatedAt.Add(time.Second)
	if _, err := setter.SetSemanticRuleEnabled(ctx, staged, finalized); err != nil {
		t.Fatalf("finalize transition: %v", err)
	}
	if _, err := setter.SetSemanticRuleEnabled(ctx, staged, finalized); err != nil {
		t.Fatalf("idempotent finalization replay: %v", err)
	}
	if err := mgr.(SemanticRuleConditionalDeleteManager).DeleteSemanticRuleConditional(ctx, staged, false); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale conditional delete error=%v, want ErrConflict", err)
	}
	if err := mgr.(SemanticRuleConditionalDeleteManager).DeleteSemanticRuleConditional(ctx, finalized, false); err != nil {
		t.Fatalf("conditional delete: %v", err)
	}
}

func TestConditionalDeleteKeepsJournalUntilEveryDependentFilePersists(t *testing.T) {
	for _, failureFile := range []string{credentialGrantsFileName, inferencePoliciesFileName, ruleStateFileName, searchIndexStateFileName, indexStateFileName, policyDecisionsFileName, semanticRulesFileName} {
		t.Run(failureFile, func(t *testing.T) {
			ctx := context.Background()
			spaceID := domainspace.SpaceID(uuid.New())
			dir := t.TempDir()
			manager := NewSpaceManager()
			if err := manager.Init(ctx, dir, spaceID); err != nil {
				t.Fatal(err)
			}
			mustCreateEmbeddingProfile(t, manager, spaceID, "profile")
			created, err := manager.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{SpaceID: spaceID, DomainID: graph.DomainID(uuid.New()), Key: "pending-delete", Enabled: true, Selector: domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}}, Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}}, ProviderBudgetTransition: domainsemantic.SemanticProviderBudgetTransitionDelete, ProviderBudgetTransitionPurgeVectors: true})
			if err != nil {
				t.Fatal(err)
			}
			concrete := manager.(*spaceManager)
			concrete.persistOverride = func(path string, value any) error {
				if filepath.Base(path) == failureFile {
					return errors.New("injected persistence failure")
				}
				return persistJSON(path, value)
			}
			if err := manager.(SemanticRuleConditionalDeleteManager).DeleteSemanticRuleConditional(ctx, created, true); err == nil {
				t.Fatal("conditional delete unexpectedly succeeded")
			}
			reopened := NewSpaceManager()
			if err := reopened.Init(ctx, dir, spaceID); err != nil {
				t.Fatal(err)
			}
			rules, err := reopened.ListSemanticRules(ctx)
			if err != nil || len(rules) != 1 || rules[0].ProviderBudgetTransition != domainsemantic.SemanticProviderBudgetTransitionDelete || !rules[0].ProviderBudgetTransitionPurgeVectors {
				t.Fatalf("failure lost delete journal: rules=%+v error=%v", rules, err)
			}
			if err := reopened.(SemanticRuleConditionalDeleteManager).DeleteSemanticRuleConditional(ctx, rules[0], true); err != nil {
				t.Fatalf("roll forward delete: %v", err)
			}
			verified := NewSpaceManager()
			if err := verified.Init(ctx, dir, spaceID); err != nil {
				t.Fatal(err)
			}
			if rules, err := verified.ListSemanticRules(ctx); err != nil || len(rules) != 0 {
				t.Fatalf("delete did not converge: rules=%+v error=%v", rules, err)
			}
		})
	}
}

func TestSpaceManagerSetSemanticRuleEnabledRejectsSameTimestampConcurrentUpdate(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	dir := t.TempDir()
	writer := NewSpaceManager()
	if err := writer.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	mustCreateEmbeddingProfile(t, writer, spaceID, "profile")
	created, err := writer.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID: spaceID, DomainID: graph.DomainID(uuid.New()), Key: "same-timestamp-rule", DisplayName: "before", Enabled: true,
		Selector:   domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}},
		Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	stale := NewSpaceManager()
	if err := stale.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	concurrent := created
	concurrent.DisplayName = "concurrent"
	concurrent.UpdatedAt = created.UpdatedAt
	if _, err := writer.UpsertSemanticRule(ctx, concurrent); err != nil {
		t.Fatal(err)
	}
	desired := created
	desired.Enabled = false
	desired.UpdatedAt = created.UpdatedAt.Add(time.Second)
	if _, err := stale.(SemanticRuleEnabledManager).SetSemanticRuleEnabled(ctx, created, desired); !errors.Is(err, ErrConflict) {
		t.Fatalf("same-timestamp concurrent update error=%v, want ErrConflict", err)
	}
	verified := NewSpaceManager()
	if err := verified.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	rules, err := verified.ListSemanticRules(ctx)
	if err != nil || len(rules) != 1 || rules[0].DisplayName != "concurrent" || !rules[0].Enabled {
		t.Fatalf("rules after rejected stale mutation=%+v err=%v", rules, err)
	}
}

func TestSpaceManagerSetSemanticRuleEnabledReloadsAcrossManagers(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	dir := t.TempDir()
	first := NewSpaceManager()
	if err := first.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	mustCreateEmbeddingProfile(t, first, spaceID, "profile")
	created, err := first.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID: spaceID, DomainID: graph.DomainID(uuid.New()), Key: "replacement-rule", Enabled: true,
		Selector:   domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Document"}},
		Embeddings: []domainsemantic.SemanticEmbeddingBinding{{Key: "search", Purpose: "semantic_search", IntelligenceProfile: "profile", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	stale := NewSpaceManager()
	if err := stale.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	if err := first.DeleteSemanticRule(ctx, created.ID, false); err != nil {
		t.Fatal(err)
	}
	replacement, err := first.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID: spaceID, DomainID: created.DomainID, Key: created.Key, Enabled: true,
		Selector: created.Selector, Source: created.Source, Embeddings: created.Embeddings,
	})
	if err != nil {
		t.Fatal(err)
	}
	setter := stale.(SemanticRuleEnabledManager)
	desired := created
	desired.Enabled = false
	desired.UpdatedAt = created.UpdatedAt.Add(time.Second)
	if _, err := setter.SetSemanticRuleEnabled(ctx, created, desired); !errors.Is(err, ErrNotFound) {
		t.Fatalf("stale cross-manager update error=%v, want ErrNotFound", err)
	}
	verified := NewSpaceManager()
	if err := verified.Init(ctx, dir, spaceID); err != nil {
		t.Fatal(err)
	}
	rules, err := verified.ListSemanticRules(ctx)
	if err != nil || len(rules) != 1 || rules[0].ID != replacement.ID || !rules[0].Enabled {
		t.Fatalf("replacement rules=%+v err=%v", rules, err)
	}
}

func TestSpaceManagerSemanticRulesLoadLegacyUnderscoreEventsAsDotted(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	dir := t.TempDir()
	legacy := semanticRulesState{Rules: []domainsemantic.SemanticGenerationRule{{
		ID:        domainsemantic.SemanticRuleID(uuid.New()),
		SpaceID:   spaceID,
		DomainID:  domainID,
		Key:       "notes-search",
		Enabled:   true,
		Trigger:   domainsemantic.SemanticTriggerPolicy{Events: []string{"node_created", "node_updated", "edge_created", "edge_deleted"}},
		Selector:  domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Note"}},
		Source:    domainsemantic.SemanticSourceAssemblyPolicy{Mode: domainsemantic.SemanticSourceSelf},
		Storage:   domainsemantic.SemanticStoragePolicy{Searchable: true, PhysicalIndex: domainsemantic.SemanticPhysicalIndexExact},
		CreatedAt: time.Now().UTC(),
		UpdatedAt: time.Now().UTC(),
	}}}
	data, err := json.Marshal(legacy)
	if err != nil {
		t.Fatalf("marshal legacy rules: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, semanticRulesFileName), data, 0o600); err != nil {
		t.Fatalf("write legacy rules: %v", err)
	}
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, dir, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	rules, err := mgr.ListSemanticRules(ctx)
	if err != nil {
		t.Fatalf("ListSemanticRules() error = %v", err)
	}
	want := []string{"node.created", "node.updated", "edge.created", "edge.deleted"}
	if len(rules) != 1 || !reflect.DeepEqual(rules[0].Trigger.Events, want) {
		t.Fatalf("loaded trigger events = %+v, want %v", rules, want)
	}
	var persisted semanticRulesState
	data, err = os.ReadFile(filepath.Join(dir, semanticRulesFileName))
	if err != nil {
		t.Fatalf("read persisted rules: %v", err)
	}
	if err := json.Unmarshal(data, &persisted); err != nil {
		t.Fatalf("unmarshal persisted rules: %v", err)
	}
	if len(persisted.Rules) != 1 || !reflect.DeepEqual(persisted.Rules[0].Trigger.Events, want) {
		t.Fatalf("persisted trigger events = %+v, want %v", persisted.Rules, want)
	}
}

func TestSpaceManagerSemanticRuleRejectsDuplicateBindingKeys(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	mgr := NewSpaceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	_, err := mgr.UpsertSemanticRule(ctx, domainsemantic.SemanticGenerationRule{
		SpaceID:  spaceID,
		DomainID: graph.DomainID(uuid.New()),
		Key:      "dup-bindings",
		Enabled:  true,
		Selector: domainsemantic.SemanticTargetSelector{Mode: domainsemantic.SemanticTargetSelectorNodeType, Labels: []string{"Note"}},
		Embeddings: []domainsemantic.SemanticEmbeddingBinding{
			{Key: "search", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true},
			{Key: " search ", VectorStoreID: domainsemantic.VectorStoreID(uuid.New()), Enabled: true},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "duplicate embedding binding key") {
		t.Fatalf("expected duplicate binding key error, got %v", err)
	}
}

func TestSpaceManagerRuleAndSearchIndexStatesPersistByRuleBinding(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	ruleID := domainsemantic.SemanticRuleID(uuid.New())
	mgr := NewSpaceManager()
	dir := t.TempDir()
	if err := mgr.Init(ctx, dir, spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	if _, err := mgr.UpsertSemanticRuleState(ctx, domainsemantic.SemanticRuleState{SemanticRuleID: ruleID, State: "active", RecordCount: 2}); err != nil {
		t.Fatalf("UpsertSemanticRuleState() error = %v", err)
	}
	first, err := mgr.UpsertSearchIndexState(ctx, domainsemantic.SemanticSearchIndexState{SemanticRuleID: ruleID, EmbeddingBindingKey: "search", State: "ready", LiveRecordCount: 2})
	if err != nil {
		t.Fatalf("UpsertSearchIndexState() error = %v", err)
	}
	second, err := mgr.UpsertSearchIndexState(ctx, domainsemantic.SemanticSearchIndexState{SemanticRuleID: ruleID, EmbeddingBindingKey: "search", State: "degraded", LiveRecordCount: 1})
	if err != nil {
		t.Fatalf("second UpsertSearchIndexState() error = %v", err)
	}
	if second.ID != first.ID {
		t.Fatalf("search index state should upsert by rule/binding: first=%s second=%s", first.ID, second.ID)
	}
	reloaded := NewSpaceManager()
	if err := reloaded.Init(ctx, dir, spaceID); err != nil {
		t.Fatalf("reload failed: %v", err)
	}
	ruleStates, err := reloaded.ListSemanticRuleStates(ctx)
	if err != nil || len(ruleStates) != 1 || ruleStates[0].SemanticRuleID != ruleID {
		t.Fatalf("unexpected rule states: states=%+v err=%v", ruleStates, err)
	}
	searchStates, err := reloaded.ListSearchIndexStates(ctx)
	if err != nil || len(searchStates) != 1 || searchStates[0].State != "degraded" {
		t.Fatalf("unexpected search states: states=%+v err=%v", searchStates, err)
	}
}

func TestMaintenanceWorkCoalescesByRuleBindingAndTarget(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	ruleID := domainsemantic.SemanticRuleID(uuid.New())
	targetID := graph.NodeID(uuid.New())
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	first, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: ruleID, EmbeddingBindingKey: "search", TargetNodeID: targetID})
	if err != nil {
		t.Fatalf("first UpsertDirtyWorkItem() error = %v", err)
	}
	second, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: ruleID, EmbeddingBindingKey: "summary", TargetNodeID: targetID})
	if err != nil {
		t.Fatalf("second UpsertDirtyWorkItem() error = %v", err)
	}
	if first.ID == second.ID {
		t.Fatalf("different binding keys should not coalesce: first=%s second=%s", first.ID, second.ID)
	}
	again, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: ruleID, EmbeddingBindingKey: "search", TargetNodeID: targetID})
	if err != nil {
		t.Fatalf("third UpsertDirtyWorkItem() error = %v", err)
	}
	if again.ID != first.ID {
		t.Fatalf("same rule/binding/target should coalesce: first=%s again=%s", first.ID, again.ID)
	}
	items, err := mgr.ListDirtyWorkItems(ctx)
	if err != nil || len(items) != 2 {
		t.Fatalf("expected two binding-aware work items, got items=%+v err=%v", items, err)
	}
}

func TestMaintenanceHistoryCompactionBoundsEventsWorkAndRestartState(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	spaceID := domainspace.SpaceID(uuid.New())
	domainA := graph.DomainID(uuid.New())
	domainB := graph.DomainID(uuid.New())
	ruleID := domainsemantic.SemanticRuleID(uuid.New())
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, root, spaceID); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 128; i++ {
		domainID := domainA
		if i%2 == 0 {
			domainID = domainB
		}
		if _, err := mgr.AppendGraphDirtyEvent(ctx, domainsemantic.GraphDirtyEvent{TxnID: uuid.New(), GraphRevision: uint64(i), SpaceID: spaceID, DomainIDs: []graph.DomainID{domainID}, UpdatedNodeIDs: []graph.NodeID{graph.NodeID(uuid.New())}, CommittedAt: time.Now().UTC()}); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: ruleID, EmbeddingBindingKey: "search", TargetNodeID: graph.NodeID(uuid.New()), Status: domainsemantic.SemanticDirtyWorkStatusComplete, FirstGraphRevision: uint64(i), LastGraphRevision: uint64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	input := CompactHistoryInput{Consumers: []MaintenanceConsumerFrontier{{Consumer: "a", DomainID: domainA, LastGraphRevision: 127}, {Consumer: "b", DomainID: domainB, LastGraphRevision: 128}}, MaxRetainedEvents: 16, MaxRetainedCompletedWork: 8}
	if err := mgr.CompactHistory(ctx, input); err != nil {
		t.Fatal(err)
	}
	events, err := mgr.ListGraphDirtyEvents(ctx)
	if err != nil || len(events) != 2 {
		t.Fatalf("expected one latest event per domain: events=%+v err=%v", events, err)
	}
	items, err := mgr.ListDirtyWorkItems(ctx)
	if err != nil || len(items) != 8 {
		t.Fatalf("completed work retention not bounded: items=%d err=%v", len(items), err)
	}
	restarted := NewMaintenanceManager()
	if err := restarted.Init(ctx, root, spaceID); err != nil {
		t.Fatal(err)
	}
	events, err = restarted.ListGraphDirtyEvents(ctx)
	if err != nil || len(events) != 2 {
		t.Fatalf("compacted events did not survive restart: events=%+v err=%v", events, err)
	}
	items, err = restarted.ListDirtyWorkItems(ctx)
	if err != nil || len(items) != 8 {
		t.Fatalf("compacted work did not survive restart: items=%d err=%v", len(items), err)
	}
}

func TestMaintenanceHistoryCompactionDetectsNoopAndRealChanges(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	spaceID := domainspace.SpaceID(uuid.New())
	manager := NewMaintenanceManager()
	if err := manager.Init(ctx, root, spaceID); err != nil {
		t.Fatal(err)
	}
	planner := manager.(HistoryCompactionPlanner)
	input := CompactHistoryInput{MaxRetainedEvents: 16, MaxRetainedCompletedWork: 8}
	changed, err := planner.WouldCompactHistoryChange(ctx, input)
	if err != nil || changed {
		t.Fatalf("empty compaction plan changed=%v err=%v, want unchanged", changed, err)
	}
	concrete := manager.(*maintenanceManager)
	statePath := concrete.workStatePath()
	stateBefore, stateErr := os.Stat(statePath)
	if stateErr != nil && !os.IsNotExist(stateErr) {
		t.Fatal(stateErr)
	}
	time.Sleep(2 * time.Millisecond)
	if err := manager.CompactHistory(ctx, input); err != nil {
		t.Fatalf("empty CompactHistory() error = %v", err)
	}
	for _, path := range []string{concrete.graphDirtyEventsPath(), concrete.workEventsPath()} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("no-op compaction unexpectedly created %s (stat err=%v)", filepath.Base(path), err)
		}
	}
	stateAfter, stateErr := os.Stat(statePath)
	if stateBefore == nil {
		if !os.IsNotExist(stateErr) {
			t.Fatalf("no-op compaction changed missing work state (stat err=%v)", stateErr)
		}
	} else if stateErr != nil || stateAfter.Size() != stateBefore.Size() || !stateAfter.ModTime().Equal(stateBefore.ModTime()) {
		t.Fatalf("no-op compaction rewrote work state: before=%v after=%v err=%v", stateBefore.ModTime(), stateAfter, stateErr)
	}

	domainID := graph.DomainID(uuid.New())
	for revision := uint64(1); revision <= 2; revision++ {
		if _, err := manager.AppendGraphDirtyEvent(ctx, domainsemantic.GraphDirtyEvent{TxnID: uuid.New(), GraphRevision: revision, SpaceID: spaceID, DomainIDs: []graph.DomainID{domainID}, CommittedAt: time.Now().UTC()}); err != nil {
			t.Fatalf("append event at revision %d: %v", revision, err)
		}
	}
	changed, err = planner.WouldCompactHistoryChange(ctx, input)
	if err != nil || !changed {
		t.Fatalf("history compaction plan changed=%v err=%v, want change", changed, err)
	}
	if err := manager.CompactHistory(ctx, input); err != nil {
		t.Fatalf("compact real history: %v", err)
	}
	events, err := manager.ListGraphDirtyEvents(ctx)
	if err != nil || len(events) != 1 || events[0].GraphRevision != 2 {
		t.Fatalf("compacted events=%+v err=%v, want latest revision only", events, err)
	}
	changed, err = planner.WouldCompactHistoryChange(ctx, input)
	if err != nil || changed {
		t.Fatalf("repeated compaction plan changed=%v err=%v, want unchanged", changed, err)
	}

	item, err := manager.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: domainsemantic.SemanticRuleID(uuid.New()), EmbeddingBindingKey: "search", TargetNodeID: graph.NodeID(uuid.New())})
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := manager.ClaimReadyWork(ctx, ClaimReadyWorkInput{Limit: 1, Now: time.Now().UTC(), ClaimedBy: "test"})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("claim work for log compaction: claimed=%+v err=%v", claimed, err)
	}
	if concrete.workLogRecords <= 1 {
		t.Fatalf("expected multiple work-log records before compaction, got %d", concrete.workLogRecords)
	}
	changed, err = planner.WouldCompactHistoryChange(ctx, input)
	if err != nil || !changed {
		t.Fatalf("work-log compaction plan changed=%v err=%v, want change", changed, err)
	}
	if err := manager.CompactHistory(ctx, input); err != nil {
		t.Fatal(err)
	}
	if concrete.workLogRecords != 1 {
		t.Fatalf("work log records after compaction=%d, want one checkpoint for item %s", concrete.workLogRecords, item.ID)
	}
	changed, err = planner.WouldCompactHistoryChange(ctx, input)
	if err != nil || changed {
		t.Fatalf("checkpointed work compaction plan changed=%v err=%v, want unchanged", changed, err)
	}
}

func TestMaintenanceWorkLogCheckpointsRetryChurnWithoutAnalyzer(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	spaceID := domainspace.SpaceID(uuid.New())
	domainID := graph.DomainID(uuid.New())
	ruleID := domainsemantic.SemanticRuleID(uuid.New())
	manager := NewMaintenanceManager()
	if err := manager.Init(ctx, root, spaceID); err != nil {
		t.Fatal(err)
	}
	concrete := manager.(*maintenanceManager)
	concrete.workLogMutationRecordLimit = 16
	item, err := manager.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, DomainID: domainID, SemanticRuleID: ruleID, EmbeddingBindingKey: "search", TargetNodeID: graph.NodeID(uuid.New())})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		claimed, err := manager.ClaimReadyWork(ctx, ClaimReadyWorkInput{Limit: 1, Now: time.Now().UTC().Add(time.Duration(i) * time.Second)})
		if err != nil || len(claimed) != 1 {
			t.Fatalf("claim %d: claimed=%+v err=%v", i, claimed, err)
		}
		if err := manager.FailWork(ctx, item.ID, WorkFailure{Retryable: true, Generation: claimed[0].Generation, FailedAt: time.Now().UTC(), Message: "retry"}); err != nil {
			t.Fatalf("fail %d: %v", i, err)
		}
	}
	claimed, err := manager.ClaimReadyWork(ctx, ClaimReadyWorkInput{Limit: 1, Now: time.Now().UTC().Add(24 * time.Hour)})
	if err != nil || len(claimed) != 1 {
		t.Fatalf("threshold claim: claimed=%+v err=%v", claimed, err)
	}
	info, err := os.Stat(filepath.Join(root, workStateDirName, workEventsFileName))
	if err != nil || info.Size() > maxWorkLogBytes {
		t.Fatalf("work log was not bounded by checkpoint: size=%v err=%v", info, err)
	}
	restarted := NewMaintenanceManager()
	if err := restarted.Init(ctx, root, spaceID); err != nil {
		t.Fatal(err)
	}
	items, err := restarted.ListDirtyWorkItems(ctx)
	if err != nil || len(items) != 1 || items[0].ID != item.ID || items[0].Status != domainsemantic.SemanticDirtyWorkStatusRunning || items[0].Attempts != 65 {
		t.Fatalf("checkpoint replay lost retry state: items=%+v err=%v", items, err)
	}
}

func TestMaintenanceWorkNormalizesLegacyIndexIDToRuleID(t *testing.T) {
	ctx := context.Background()
	spaceID := domainspace.SpaceID(uuid.New())
	indexID := domainsemantic.SemanticIndexID(uuid.New())
	targetID := graph.NodeID(uuid.New())
	mgr := NewMaintenanceManager()
	if err := mgr.Init(ctx, t.TempDir(), spaceID); err != nil {
		t.Fatalf("init failed: %v", err)
	}
	item, err := mgr.UpsertDirtyWorkItem(ctx, domainsemantic.SemanticDirtyWorkItem{SpaceID: spaceID, SemanticIndexID: indexID, TargetNodeID: targetID})
	if err != nil {
		t.Fatalf("UpsertDirtyWorkItem() error = %v", err)
	}
	if item.SemanticRuleID != domainsemantic.SemanticRuleID(indexID) || item.SemanticIndexID != indexID {
		t.Fatalf("legacy item was not normalized: %+v", item)
	}
}
