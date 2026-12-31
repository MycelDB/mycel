package admin

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	catalogservice "github.com/myceldb/mycel/internal/catalog/service"
	daemonauth "github.com/myceldb/mycel/internal/daemon/auth"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

type controlPlaneForwardAuthorizer struct {
	allowed    bool
	principal  string
	capability string
}

func (a *controlPlaneForwardAuthorizer) HasCapability(_ context.Context, principal, capability string) (bool, error) {
	a.principal = principal
	a.capability = capability
	return a.allowed, nil
}

func TestReadForwardedInferenceControlPlaneReauthorizesTargetRead(t *testing.T) {
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{
		Kind:          daemonauth.PrincipalKindHuman,
		PrincipalID:   "operator-1",
		AuthSessionID: "session-1",
	})
	module := inferenceservice.NewModule()
	host := runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if result := module.Init(ctx, host); !result.OK {
		t.Fatalf("init inference module: %#v", result)
	}
	profile, err := module.CreateInferenceProfile(ctx, inferenceservice.CreateInferenceProfileInput{
		Scope:          domaininference.ResourceScope{},
		Key:            "forwarded-profile",
		DisplayName:    "Forwarded profile",
		IdempotencyKey: "forwarded-profile",
	})
	if err != nil {
		t.Fatal(err)
	}

	authorizer := &controlPlaneForwardAuthorizer{allowed: true}
	service := NewAdminInferenceService(nil, module, authorizer)
	payload, err := json.Marshal(forwardedInferenceControlPlaneRead{ID: profile.ID})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := service.readForwardedInferenceControlPlane(ctx, "get_profile", payload)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := reply.(*wrapperspb.BytesValue)
	if !ok {
		t.Fatalf("reply type = %T, want *wrapperspb.BytesValue", reply)
	}
	var got domaininference.InferenceProfile
	if err := json.Unmarshal(value.GetValue(), &got); err != nil {
		t.Fatal(err)
	}
	if got.ID != profile.ID || authorizer.principal != "operator-1" || authorizer.capability != capInferenceProfileRead {
		t.Fatalf("forwarded profile=%+v auth=(%q,%q)", got, authorizer.principal, authorizer.capability)
	}

	authorizer.allowed = false
	if _, err := service.readForwardedInferenceControlPlane(ctx, "get_profile", payload); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("denied forwarded profile code=%v err=%v", status.Code(err), err)
	}
}

func TestReadForwardedEmbeddingTypeUsageClaimsReauthorizesTargetRead(t *testing.T) {
	ctx := daemonauth.ContextWithPrincipal(context.Background(), daemonauth.Principal{
		Kind: daemonauth.PrincipalKindHuman, PrincipalID: "operator-1", AuthSessionID: "session-1",
	})
	catalog := catalogservice.NewModule()
	host := runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if result := catalog.Init(ctx, host); !result.OK {
		t.Fatalf("init embedding catalog: %#v", result)
	}
	authorizer := &controlPlaneForwardAuthorizer{allowed: true}
	service := NewAdminInferenceService(nil, inferenceservice.NewModule(), authorizer).WithEmbeddingTypeCatalog(catalog)
	payload, err := json.Marshal(forwardedInferenceControlPlaneRead{EmbeddingTypeID: "type-1"})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := service.readForwardedInferenceControlPlane(ctx, "list_embedding_type_usage_claims", payload)
	if err != nil {
		t.Fatal(err)
	}
	value, ok := reply.(*wrapperspb.BytesValue)
	if !ok {
		t.Fatalf("reply type = %T, want *wrapperspb.BytesValue", reply)
	}
	var claims []map[string]any
	if err := json.Unmarshal(value.GetValue(), &claims); err != nil || len(claims) != 0 {
		t.Fatalf("usage claims=%v decode error=%v", claims, err)
	}
	if authorizer.principal != "operator-1" || authorizer.capability != capEmbeddingTypeRead {
		t.Fatalf("forwarded usage-claim authorization=(%q,%q)", authorizer.principal, authorizer.capability)
	}

	authorizer.allowed = false
	if _, err := service.readForwardedInferenceControlPlane(ctx, "list_embedding_type_usage_claims", payload); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("denied forwarded usage claims code=%v err=%v", status.Code(err), err)
	}
}
