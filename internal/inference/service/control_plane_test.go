package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/encryption"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type controlPlaneEncryptionHost struct {
	*runtimetest.Host
	service *encryption.Service
}

func (h controlPlaneEncryptionHost) EncryptionService() *encryption.Service { return h.service }

func newControlPlaneTestModule(t *testing.T, dataDir string) *Module {
	t.Helper()
	module := NewModule()
	host := runtimetest.New(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if result := module.Init(context.Background(), host); !result.OK {
		t.Fatalf("init inference module: %#v", result)
	}
	return module
}

func endpointCatalogInput(scope inference.ResourceScope, key string) CreateInferenceCatalogResourceInput {
	return CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceEndpoint, Scope: scope, Key: key, DisplayName: "Endpoint " + key, IdempotencyKey: "endpoint:" + key, InitialVersion: inference.InferenceCatalogVersion{Endpoint: &inference.EndpointVersionContract{ConnectorType: "openai-compatible", EndpointURL: "https://inference.example.test/v1", NetworkClass: "PUBLIC_INTERNET", PrivacyClass: "THIRD_PARTY", CredentialAuthTypes: []string{"BEARER"}}}}
}

func modelCatalogInput(scope inference.ResourceScope, key string) CreateInferenceCatalogResourceInput {
	return CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceModel, Scope: scope, Key: key, DisplayName: "Model " + key, IdempotencyKey: "model:" + key, InitialVersion: inference.InferenceCatalogVersion{Model: &inference.ModelVersionContract{Kind: string(inference.ModelKindGenerative), ProviderModelName: "fixture-model", Preprocessing: inference.PreprocessingContract{ContractID: "fixture-preprocessing", ContractVersion: 1, StructuralFingerprint: "preprocessing-fingerprint"}, Output: inference.OutputContract{OutputSchemaID: "fixture-output", StructuralFingerprint: "output-fingerprint"}}}}
}

func TestInferenceControlPlaneCatalogLifecycleAndPersistence(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	module := newControlPlaneTestModule(t, dataDir)
	scope := inference.ResourceScope{}
	endpoint, endpointVersion, err := module.CreateInferenceCatalogResource(ctx, endpointCatalogInput(scope, "primary"))
	if err != nil {
		t.Fatal(err)
	}
	model, modelVersion, err := module.CreateInferenceCatalogResource(ctx, modelCatalogInput(scope, "chat"))
	if err != nil {
		t.Fatal(err)
	}
	capabilityInput := CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceCapability, Scope: scope, Key: "chat-primary", DisplayName: "Chat primary", IdempotencyKey: "capability:chat-primary", InitialVersion: inference.InferenceCatalogVersion{Capability: &inference.CapabilityVersionContract{EndpointVersionID: endpointVersion.ID, ModelVersionID: modelVersion.ID, Operation: string(inference.OperationChat), BatchingMode: "SINGLE"}}}
	capability, capabilityVersion, err := module.CreateInferenceCatalogResource(ctx, capabilityInput)
	if err != nil {
		t.Fatal(err)
	}
	if len(capabilityVersion.ResolvedDependencies) != 2 || capability.ActiveVersionID != capabilityVersion.ID {
		t.Fatalf("capability version = %+v", capabilityVersion)
	}

	second, err := module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{Kind: inference.CatalogResourceEndpoint, ResourceID: endpoint.ID, Scope: scope, Endpoint: &inference.EndpointVersionContract{ConnectorType: "openai-compatible", EndpointURL: "https://inference-2.example.test/v1", NetworkClass: "PUBLIC_INTERNET", PrivacyClass: "THIRD_PARTY", CredentialAuthTypes: []string{"BEARER"}}, ExpectedETag: endpoint.ETag, IdempotencyKey: "endpoint:primary:v2"})
	if err != nil {
		t.Fatal(err)
	}
	if second.Version != 2 {
		t.Fatalf("endpoint version = %d, want 2", second.Version)
	}
	if _, err := module.ActivateInferenceCatalogVersion(ctx, inference.ResourceScope{SpaceID: uuid.NewString()}, second.ID, second.ETag, "wrong-scope"); status.Code(err) != codes.NotFound {
		t.Fatalf("wrong-scope activation code = %v, want NOT_FOUND (err=%v)", status.Code(err), err)
	}
	if _, err := module.RetireInferenceCatalogVersion(ctx, scope, endpointVersion.ID, endpointVersion.ETag, "retire-referenced"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("retire referenced endpoint code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.ActivateInferenceCatalogVersion(ctx, scope, second.ID, second.ETag, "activate-v2"); err != nil {
		t.Fatal(err)
	}
	storedEndpoint, err := module.GetInferenceCatalogResource(ctx, scope, inference.CatalogResourceEndpoint, endpoint.ID)
	if err != nil || storedEndpoint.ActiveVersionID != second.ID {
		t.Fatalf("active endpoint = %+v, %v", storedEndpoint, err)
	}

	restarted := newControlPlaneTestModule(t, dataDir)
	storedCapability, err := restarted.GetInferenceCatalogResource(ctx, scope, inference.CatalogResourceCapability, capability.ID)
	if err != nil || storedCapability.ActiveVersionID != capabilityVersion.ID {
		t.Fatalf("restarted capability = %+v, %v", storedCapability, err)
	}
	if got, err := restarted.GetInferenceCatalogVersion(ctx, scope, second.ID); err != nil || got.StructuralFingerprint != second.StructuralFingerprint {
		t.Fatalf("restarted endpoint version = %+v, %v", got, err)
	}
	orphan, orphanVersion, err := restarted.CreateInferenceCatalogResource(ctx, endpointCatalogInput(scope, "retire-active"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.RetireInferenceCatalogVersion(ctx, scope, orphanVersion.ID, orphanVersion.ETag, "retire-active-version"); err != nil {
		t.Fatalf("retire active catalog version = %v", err)
	}
	retiredOrphan, err := restarted.GetInferenceCatalogResource(ctx, scope, inference.CatalogResourceEndpoint, orphan.ID)
	if err != nil || retiredOrphan.ActiveVersionID != "" {
		t.Fatalf("retired active catalog resource = %+v, %v", retiredOrphan, err)
	}
	_ = model
}

func TestInferenceControlPlaneRejectsStaleCatalogRootETagWithoutPartialVersion(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{}
	root, initial, err := module.CreateInferenceCatalogResource(ctx, endpointCatalogInput(scope, "stale-etag"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{
		Kind:           inference.CatalogResourceEndpoint,
		ResourceID:     root.ID,
		Scope:          scope,
		ExpectedETag:   root.ETag,
		IdempotencyKey: "stale-etag:v2",
		Endpoint: &inference.EndpointVersionContract{
			ConnectorType:       "openai-compatible",
			EndpointURL:         "https://inference-2.example.test/v1",
			NetworkClass:        "PUBLIC_INTERNET",
			PrivacyClass:        "THIRD_PARTY",
			CredentialAuthTypes: []string{"BEARER"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.ActivateInferenceCatalogVersion(ctx, scope, second.ID, second.ETag, "stale-etag:activate-v2"); err != nil {
		t.Fatal(err)
	}
	if _, err := module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{
		Kind:           inference.CatalogResourceEndpoint,
		ResourceID:     root.ID,
		Scope:          scope,
		ExpectedETag:   root.ETag,
		IdempotencyKey: "stale-etag:v3",
		Endpoint: &inference.EndpointVersionContract{
			ConnectorType:       "openai-compatible",
			EndpointURL:         "https://inference-3.example.test/v1",
			NetworkClass:        "PUBLIC_INTERNET",
			PrivacyClass:        "THIRD_PARTY",
			CredentialAuthTypes: []string{"BEARER"},
		},
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("stale catalog root etag code = %v, want ABORTED (err=%v)", status.Code(err), err)
	}
	versions, err := module.ListInferenceCatalogVersions(ctx, scope, inference.CatalogResourceEndpoint, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(versions) != 2 || versions[0].ID != initial.ID || versions[1].ID != second.ID {
		t.Fatalf("catalog versions after stale write = %+v", versions)
	}
}

func TestInferenceControlPlaneIdempotencyAndSecretParameterRejection(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	input := endpointCatalogInput(scope, "idempotent")
	first, firstVersion, err := module.CreateInferenceCatalogResource(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	second, secondVersion, err := module.CreateInferenceCatalogResource(ctx, input)
	if err != nil {
		t.Fatalf("idempotent replay: %v", err)
	}
	if second.ID != first.ID || secondVersion.ID != firstVersion.ID {
		t.Fatalf("idempotent identities changed: %+v/%+v", second, secondVersion)
	}

	secretInput := endpointCatalogInput(scope, "secret")
	secretInput.InitialVersion.Endpoint.ParameterDefinitions = []inference.ParameterDefinition{{Name: "api_key", ValueType: "STRING", Sensitive: true}}
	secretInput.InitialVersion.Endpoint.ResolvedParameters = map[string]catalogmodel.ParameterValue{"api_key": {Kind: catalogmodel.ParameterString, String: "must-not-persist"}}
	if _, _, err := module.CreateInferenceCatalogResource(ctx, secretInput); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("sensitive parameter code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
}

func TestInferenceControlPlaneEncryptedPersistence(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	service, err := encryption.NewService(ctx, encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))})
	if err != nil {
		t.Fatal(err)
	}
	newEncrypted := func() *Module {
		module := NewModule()
		host := controlPlaneEncryptionHost{Host: runtimetest.New(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil))), service: service}
		if result := module.Init(ctx, host); !result.OK {
			t.Fatalf("init encrypted inference module: %#v", result)
		}
		return module
	}
	module := newEncrypted()
	created, _, err := module.CreateInferenceCatalogResource(ctx, endpointCatalogInput(inference.ResourceScope{}, "encrypted-fixture"))
	if err != nil {
		t.Fatal(err)
	}
	profile, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: inference.ResourceScope{}, Key: "encrypted-profile", DisplayName: "Encrypted profile", IdempotencyKey: "encrypted-profile"})
	if err != nil {
		t.Fatal(err)
	}
	budget, err := module.CreateInferenceBudgetPolicy(ctx, CreateInferenceBudgetPolicyInput{Scope: inference.ResourceScope{}, Key: "encrypted-budget", DisplayName: "Encrypted budget", IdempotencyKey: "encrypted-budget"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "encrypted-fixture") || strings.Contains(string(raw), "inference.example.test") || strings.Contains(string(raw), "encrypted-profile") || strings.Contains(string(raw), "encrypted-budget") {
		t.Fatal("encrypted control-plane file contains plaintext catalog data")
	}
	restarted := newEncrypted()
	if got, err := restarted.GetInferenceCatalogResource(ctx, inference.ResourceScope{}, inference.CatalogResourceEndpoint, created.ID); err != nil || got.Key != "encrypted-fixture" {
		t.Fatalf("encrypted restart resource = %+v, %v", got, err)
	}
	if got, err := restarted.GetInferenceProfile(ctx, inference.ResourceScope{}, profile.ID); err != nil || got.Key != profile.Key {
		t.Fatalf("encrypted restart profile = %+v, %v", got, err)
	}
	if got, err := restarted.GetInferenceBudgetPolicy(ctx, inference.ResourceScope{}, budget.ID); err != nil || got.Key != budget.Key {
		t.Fatalf("encrypted restart budget = %+v, %v", got, err)
	}
}

func TestInferenceControlPlaneOlderStateMigratesWithoutDataLoss(t *testing.T) {
	for _, version := range []int{1, 2, 3, 4, 5} {
		t.Run(fmt.Sprintf("version-%d", version), func(t *testing.T) {
			ctx := context.Background()
			dataDir := t.TempDir()
			module := newControlPlaneTestModule(t, dataDir)
			created, _, err := module.CreateInferenceCatalogResource(ctx, endpointCatalogInput(inference.ResourceScope{}, fmt.Sprintf("version-%d", version)))
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var state map[string]any
			if err := json.Unmarshal(raw, &state); err != nil {
				t.Fatal(err)
			}
			state["version"] = float64(version)
			raw, err = json.Marshal(state)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			restarted := newControlPlaneTestModule(t, dataDir)
			if got, err := restarted.GetInferenceCatalogResource(ctx, inference.ResourceScope{}, inference.CatalogResourceEndpoint, created.ID); err != nil || got.Key != created.Key {
				t.Fatalf("migrated resource = %+v, %v", got, err)
			}
		})
	}
}

func TestInferenceControlPlaneTamperedManagedStateFailsClosed(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	module := newControlPlaneTestModule(t, dataDir)
	profile, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: inference.ResourceScope{}, Key: "tampered-profile", DisplayName: "Tampered profile", IdempotencyKey: "tampered-profile"})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var state inferenceControlState
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatal(err)
	}
	item := state.Profiles[profile.ID]
	item.DisplayName = "silently changed"
	state.Profiles[profile.ID] = item
	raw, err = json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	restarted := NewModule()
	host := runtimetest.New(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if result := restarted.Init(ctx, host); result.OK {
		t.Fatalf("tampered control-plane state unexpectedly initialized: %#v", result)
	}
}

func TestInferenceControlPlaneCorruptStateFailsClosed(t *testing.T) {
	dataDir := t.TempDir()
	path := filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json")
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	module := NewModule()
	host := runtimetest.New(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if result := module.Init(context.Background(), host); result.OK {
		t.Fatalf("corrupt control-plane state unexpectedly initialized: %#v", result)
	}
}

func TestInferenceControlPlaneRaftApplyIsDeterministic(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	input := endpointCatalogInput(inference.ResourceScope{}, "raft")
	resourceID := uuid.NewSHA1(inferenceCatalogResourceNamespace, []byte("raft-resource")).String()
	versionID := uuid.NewSHA1(inferenceCatalogVersionNamespace, []byte("raft-version")).String()
	now := module.startedAt
	resource := inference.InferenceCatalogResource{ID: resourceID, Kind: input.Kind, Scope: input.Scope, Key: input.Key, DisplayName: input.DisplayName, ActiveVersionID: versionID, CreateTime: now, UpdateTime: now}
	resource.ETag = inferenceCatalogResourceETag(resource)
	version := input.InitialVersion
	version.ID, version.ResourceID, version.Kind, version.Scope, version.Version = versionID, resourceID, input.Kind, input.Scope, 1
	version.Lifecycle, version.Readiness, version.CreateTime, version.UpdateTime = catalogmodel.LifecycleActive, catalogmodel.ReadinessReady, now, now
	if err := module.prepareInferenceCatalogVersion(ctx, &version); err != nil {
		t.Fatal(err)
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCreateResource, CommandID: "raft-create", At: now, Resource: &resource, CatalogVersion: &version}
	payload, err := json.Marshal(mutation)
	if err != nil {
		t.Fatal(err)
	}
	sm := AuthorizationRaftStateMachine{Module: module}
	if !sm.SupportsRaftCommandRecord(consensus.CommandScopeSystem, recordTypeInferenceControlPlane) {
		t.Fatal("control-plane raft record is not advertised")
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceControlPlane, payload, mutation.CommandID)
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 1, RaftTerm: 1}, cmd); err != nil {
		t.Fatal(err)
	}
	if err := sm.ApplyCommand(ctx, consensus.ApplyContext{RaftIndex: 2, RaftTerm: 1}, cmd); err != nil {
		t.Fatalf("raft replay: %v", err)
	}
	stored, err := module.GetInferenceCatalogResource(ctx, input.Scope, input.Kind, resourceID)
	if err != nil || stored.ActiveVersionID != versionID {
		t.Fatalf("stored raft resource = %+v, %v", stored, err)
	}
}

func TestInferenceControlPlaneEmbeddingModelRequiresExactOutputContract(t *testing.T) {
	module := newControlPlaneTestModule(t, t.TempDir())
	input := modelCatalogInput(inference.ResourceScope{}, "embedding")
	input.InitialVersion.Model.Kind = string(inference.ModelKindEmbedding)
	input.InitialVersion.Model.EmbeddingTypeID = uuid.NewString()
	input.InitialVersion.Model.EmbeddingTypeFingerprint = "type-a"
	input.InitialVersion.Model.Output.EmbeddingTypeID = input.InitialVersion.Model.EmbeddingTypeID
	input.InitialVersion.Model.Output.EmbeddingTypeFingerprint = "type-b"
	if _, _, err := module.CreateInferenceCatalogResource(context.Background(), input); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("incompatible embedding output code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
}
