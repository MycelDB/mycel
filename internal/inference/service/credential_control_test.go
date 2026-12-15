package service

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/encryption"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newEncryptedCredentialModule(t *testing.T, dataDir string, enc *encryption.Service) *Module {
	t.Helper()
	module := NewModule()
	host := controlPlaneEncryptionHost{Host: runtimetest.New(dataDir, slog.New(slog.NewTextHandler(io.Discard, nil))), service: enc}
	if result := module.Init(context.Background(), host); !result.OK {
		t.Fatalf("init encrypted inference module: %#v", result)
	}
	return module
}

func newCredentialEncryptionService(t *testing.T) *encryption.Service {
	t.Helper()
	service, err := encryption.NewService(context.Background(), encryption.Config{AtRest: encryption.ModeEnabled, KEKProvider: encryption.ProviderStaticEnv, StaticKeyB64: base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))})
	if err != nil {
		t.Fatal(err)
	}
	return service
}

func credentialEndpointInput(scope inference.ResourceScope, key string, authType string) CreateInferenceCatalogResourceInput {
	input := endpointCatalogInput(scope, key)
	input.InitialVersion.Endpoint.CredentialAuthTypes = []string{authType}
	return input
}

func TestManagedInferenceCredentialEncryptedLifecycleReplayAndRecovery(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	enc := newCredentialEncryptionService(t)
	module := newEncryptedCredentialModule(t, dataDir, enc)
	scope := inference.ResourceScope{SpaceID: uuid.NewString()}
	endpoint, _, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "credential-endpoint", "BEARER"))
	if err != nil {
		t.Fatal(err)
	}
	created, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "primary", DisplayName: "Primary", EndpointID: endpoint.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("first-secret-value"), IdempotencyKey: "credential-create"})
	if err != nil {
		t.Fatal(err)
	}
	if created.CurrentSecretVersion != 1 || created.SecretSuffix == "" || created.SecretSuffix == "alue" || created.AuthorizationRevisionToken == "" {
		t.Fatalf("created credential = %+v", created)
	}
	if replayed, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "primary", DisplayName: "Primary", EndpointID: endpoint.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("first-secret-value"), IdempotencyKey: "credential-create"}); err != nil || replayed.UpdateRevision != created.UpdateRevision {
		t.Fatalf("create replay = %+v, %v", replayed, err)
	}
	if _, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "primary", DisplayName: "Primary", EndpointID: endpoint.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("different-secret"), IdempotencyKey: "credential-create"}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("create conflict code = %v, want ALREADY_EXISTS (err=%v)", status.Code(err), err)
	}
	incompatibleEndpoint, err := module.CreateInferenceCatalogVersion(ctx, CreateInferenceCatalogVersionInput{Kind: inference.CatalogResourceEndpoint, ResourceID: endpoint.ID, Scope: scope, Endpoint: &inference.EndpointVersionContract{ConnectorType: "openai-compatible", EndpointURL: "https://inference-2.example.test/v1", NetworkClass: "PUBLIC_INTERNET", PrivacyClass: "THIRD_PARTY", CredentialAuthTypes: []string{"NONE"}}, ExpectedETag: endpoint.ETag, IdempotencyKey: "credential-endpoint-v2"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.ActivateInferenceCatalogVersion(ctx, scope, incompatibleEndpoint.ID, incompatibleEndpoint.ETag, "activate-incompatible-credential-endpoint"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("incompatible endpoint activation code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}

	rotated, err := module.RotateInferenceCredential(ctx, RotateInferenceCredentialInput{Scope: scope, CredentialID: created.ID, SecretValue: []byte("second-secret-value"), ExpectedETag: created.ETag, IdempotencyKey: "credential-rotate-2"})
	if err != nil {
		t.Fatal(err)
	}
	if rotated.CurrentSecretVersion != 2 || rotated.AuthorizationRevisionToken == created.AuthorizationRevisionToken {
		t.Fatalf("rotated credential = %+v", rotated)
	}
	third, err := module.RotateInferenceCredential(ctx, RotateInferenceCredentialInput{Scope: scope, CredentialID: created.ID, SecretValue: []byte("third-secret-value"), ExpectedETag: rotated.ETag, IdempotencyKey: "credential-rotate-3"})
	if err != nil {
		t.Fatal(err)
	}
	replayedRotation, err := module.RotateInferenceCredential(ctx, RotateInferenceCredentialInput{Scope: scope, CredentialID: created.ID, SecretValue: []byte("second-secret-value"), ExpectedETag: created.ETag, IdempotencyKey: "credential-rotate-2"})
	if err != nil || replayedRotation.CurrentSecretVersion != 2 || replayedRotation.UpdateRevision != rotated.UpdateRevision {
		t.Fatalf("rotation replay = %+v, %v", replayedRotation, err)
	}
	if third.CurrentSecretVersion != 3 {
		t.Fatalf("third rotation = %+v", third)
	}

	raw, err := os.ReadFile(filepath.Join(dataDir, "meta", "inference_runtime", "control_plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"first-secret-value", "second-secret-value", "third-secret-value", "credential-endpoint", "primary"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("encrypted control-plane state contains %q", forbidden)
		}
	}
	restarted := newEncryptedCredentialModule(t, dataDir, enc)
	stored, err := restarted.GetInferenceCredential(ctx, scope, created.ID)
	if err != nil || stored.CurrentSecretVersion != 3 {
		t.Fatalf("restarted credential = %+v, %v", stored, err)
	}

	snapshot, err := (AuthorizationRaftStateMachine{Module: restarted}).Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(snapshot), "third-secret-value") {
		t.Fatal("inference snapshot contains plaintext credential secret")
	}
	restored := newEncryptedCredentialModule(t, t.TempDir(), enc)
	if err := (AuthorizationRaftStateMachine{Module: restored}).RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if got, err := restored.GetInferenceCredential(ctx, scope, created.ID); err != nil || got.CurrentSecretVersion != 3 {
		t.Fatalf("snapshot credential = %+v, %v", got, err)
	}
	var corrupt inferenceSystemSnapshot
	if err := json.Unmarshal(snapshot, &corrupt); err != nil {
		t.Fatal(err)
	}
	for key, version := range corrupt.ControlPlane.CredentialSecretVersions {
		version.Ciphertext[len(version.Ciphertext)-1] ^= 0xff
		corrupt.ControlPlane.CredentialSecretVersions[key] = version
		break
	}
	corruptSnapshot, err := json.Marshal(corrupt)
	if err != nil {
		t.Fatal(err)
	}
	corruptTarget := newEncryptedCredentialModule(t, t.TempDir(), enc)
	if err := (AuthorizationRaftStateMachine{Module: corruptTarget}).RestoreSnapshot(corruptSnapshot); err == nil {
		t.Fatal("corrupt credential ciphertext snapshot unexpectedly restored")
	}
}

func TestManagedInferenceCredentialRequiresEncryptionAndEndpointAuthMatch(t *testing.T) {
	ctx := context.Background()
	module := newControlPlaneTestModule(t, t.TempDir())
	scope := inference.ResourceScope{}
	bearerEndpoint, _, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "bearer", "BEARER"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "unencrypted", DisplayName: "Unencrypted", EndpointID: bearerEndpoint.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("secret"), IdempotencyKey: "unencrypted"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unencrypted credential code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	noneEndpoint, _, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "none", "NONE"))
	if err != nil {
		t.Fatal(err)
	}
	none, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "none", DisplayName: "None", EndpointID: noneEndpoint.ID, AuthType: inference.CredentialAuthNone, IdempotencyKey: "none"})
	if err != nil || none.CurrentSecretVersion != 0 {
		t.Fatalf("credential-free metadata = %+v, %v", none, err)
	}
	if _, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "mismatch", DisplayName: "Mismatch", EndpointID: noneEndpoint.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("secret"), IdempotencyKey: "mismatch"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("auth mismatch code = %v, want INVALID_ARGUMENT (err=%v)", status.Code(err), err)
	}
}

func TestManagedInferenceCredentialRevocationAndProfileUsageFence(t *testing.T) {
	ctx := context.Background()
	module := newEncryptedCredentialModule(t, t.TempDir(), newCredentialEncryptionService(t))
	scope := inference.ResourceScope{}
	endpointRoot, endpoint, err := module.CreateInferenceCatalogResource(ctx, credentialEndpointInput(scope, "profile-credential-endpoint", "BEARER"))
	if err != nil {
		t.Fatal(err)
	}
	_, model, err := module.CreateInferenceCatalogResource(ctx, modelCatalogInput(scope, "credential-profile-model"))
	if err != nil {
		t.Fatal(err)
	}
	_, capability, err := module.CreateInferenceCatalogResource(ctx, CreateInferenceCatalogResourceInput{Kind: inference.CatalogResourceCapability, Scope: scope, Key: "credential-profile-capability", DisplayName: "Credential profile capability", IdempotencyKey: "credential-profile-capability", InitialVersion: inference.InferenceCatalogVersion{Capability: &inference.CapabilityVersionContract{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, Operation: string(inference.OperationChat), BatchingMode: "SINGLE"}}})
	if err != nil {
		t.Fatal(err)
	}
	credential, err := module.CreateInferenceCredential(ctx, CreateInferenceCredentialInput{Scope: scope, Key: "profile-credential", DisplayName: "Profile credential", EndpointID: endpointRoot.ID, AuthType: inference.CredentialAuthBearer, SecretValue: []byte("profile-secret"), IdempotencyKey: "profile-credential"})
	if err != nil {
		t.Fatal(err)
	}
	profile, err := module.CreateInferenceProfile(ctx, CreateInferenceProfileInput{Scope: scope, Key: "credential-profile", DisplayName: "Credential profile", IdempotencyKey: "credential-profile"})
	if err != nil {
		t.Fatal(err)
	}
	version, err := module.CreateInferenceProfileVersion(ctx, CreateInferenceProfileVersionInput{ProfileID: profile.ID, Scope: scope, Operation: string(inference.OperationChat), UsageModes: []inference.WorkloadMode{inference.WorkloadInteractive}, ModelVersionID: model.ID, Preprocessing: model.Model.Preprocessing, Output: model.Model.Output, RoutePolicy: inference.RoutePolicyContract{MaximumAttempts: 1, OrderedTargets: []inference.RouteTarget{{EndpointVersionID: endpoint.ID, ModelVersionID: model.ID, CapabilityVersionID: capability.ID, CredentialID: credential.ID, Priority: 1}}}, ExpectedETag: profile.ETag, IdempotencyKey: "credential-profile-v1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(version.ResolvedDependencies) != 4 {
		t.Fatalf("profile credential dependencies = %+v", version.ResolvedDependencies)
	}
	if _, _, err := module.ActivateInferenceProfileVersion(ctx, scope, version.ID, version.ETag, "activate-credential-profile"); err != nil {
		t.Fatal(err)
	}
	revoked, err := module.SetInferenceCredentialStatus(ctx, scope, credential.ID, inference.ManagedCredentialRevoked, "operator revocation", credential.ETag, "revoke-profile-credential")
	if err != nil || revoked.Status != inference.ManagedCredentialRevoked || revoked.RevokeTime.IsZero() {
		t.Fatalf("revoked credential = %+v, %v", revoked, err)
	}
	if _, err := module.RotateInferenceCredential(ctx, RotateInferenceCredentialInput{Scope: scope, CredentialID: credential.ID, SecretValue: []byte("must-not-rotate"), ExpectedETag: revoked.ETag, IdempotencyKey: "rotate-revoked"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("rotate revoked code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	if _, err := module.DeleteInferenceCredential(ctx, scope, credential.ID, revoked.ETag, "delete-referenced-credential"); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("delete referenced code = %v, want FAILED_PRECONDITION (err=%v)", status.Code(err), err)
	}
	retired, err := module.SetInferenceProfileVersionLifecycle(ctx, scope, version.ID, catalogmodel.LifecycleRetired, version.ETag, "retire-credential-profile")
	if err != nil || retired.Lifecycle != catalogmodel.LifecycleRetired {
		t.Fatalf("retired profile = %+v, %v", retired, err)
	}
	deleted, err := module.DeleteInferenceCredential(ctx, scope, credential.ID, revoked.ETag, "delete-credential")
	if err != nil || deleted.DeleteTime.IsZero() || deleted.CurrentSecretVersion != 0 || deleted.SecretSuffix != "" {
		t.Fatalf("deleted credential = %+v, %v", deleted, err)
	}
	module.controlMu.RLock()
	secretCount := len(module.controlState.CredentialSecretVersions)
	module.controlMu.RUnlock()
	if secretCount != 0 {
		t.Fatalf("deleted credential retained %d secret versions", secretCount)
	}
	if _, err := module.GetInferenceCredential(ctx, scope, credential.ID); status.Code(err) != codes.NotFound {
		t.Fatalf("deleted credential get code = %v, want NOT_FOUND (err=%v)", status.Code(err), err)
	}
}
