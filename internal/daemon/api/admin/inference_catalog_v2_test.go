package admin

import (
	"context"
	"io"
	"log/slog"
	"testing"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
	"github.com/myceldb/mycel/internal/runtime/runtimetest"
)

func newReplacementInferenceCatalogService(t *testing.T) *AdminInferenceService {
	t.Helper()
	module := inferenceservice.NewModule()
	host := runtimetest.New(t.TempDir(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if result := module.Init(context.Background(), host); !result.OK {
		t.Fatalf("init inference module: %#v", result)
	}
	return NewAdminInferenceService(nil, module, fakeAuthorizer{allowed: true})
}

func TestReplacementInferenceCatalogEndpointModelCapabilityLifecycle(t *testing.T) {
	ctx := authenticatedContext()
	service := newReplacementInferenceCatalogService(t)
	endpoint, err := service.CreateInferenceEndpoint(ctx, &adminv1.CreateInferenceEndpointRequest{Key: "primary", DisplayName: "Primary", IdempotencyKey: "endpoint-primary", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY, CredentialAuthTypes: []commonv1.InferenceCredentialAuthType{commonv1.InferenceCredentialAuthType_INFERENCE_CREDENTIAL_AUTH_TYPE_BEARER}}})
	if err != nil {
		t.Fatal(err)
	}
	if endpoint.GetInferenceEndpoint().GetActiveVersionId() != endpoint.GetInitialVersion().GetInferenceCatalogVersionId() || len(endpoint.GetInitialVersion().GetStructuralFingerprint()) != 32 {
		t.Fatalf("endpoint response = %+v", endpoint)
	}
	model, err := service.CreateInferenceModel(ctx, &adminv1.CreateInferenceModelRequest{Key: "chat", DisplayName: "Chat", IdempotencyKey: "model-chat", InitialVersion: &adminv1.InferenceModelVersion{Kind: commonv1.InferenceModelKind_INFERENCE_MODEL_KIND_GENERATIVE, ProviderModelName: "fixture-chat", PreprocessingContract: &commonv1.InferencePreprocessingContract{ContractId: "fixture", ContractVersion: 1, StructuralFingerprint: []byte("preprocessing")}, OutputContract: &commonv1.InferenceOutputContract{OutputSchemaId: "fixture-output", StructuralFingerprint: []byte("output")}}})
	if err != nil {
		t.Fatal(err)
	}
	capability, err := service.CreateInferenceCapability(ctx, &adminv1.CreateInferenceCapabilityRequest{Key: "chat-primary", DisplayName: "Chat primary", IdempotencyKey: "cap-chat-primary", InitialVersion: &adminv1.InferenceCapabilityVersion{EndpointVersionId: endpoint.GetInitialVersion().GetInferenceCatalogVersionId(), ModelVersionId: model.GetInitialVersion().GetInferenceCatalogVersionId(), Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT, BatchingMode: commonv1.InferenceBatchingMode_INFERENCE_BATCHING_MODE_SINGLE}})
	if err != nil {
		t.Fatal(err)
	}
	if len(capability.GetInitialVersion().GetResolvedDependencies()) != 2 {
		t.Fatalf("capability dependencies = %+v", capability.GetInitialVersion().GetResolvedDependencies())
	}
	listed, err := service.ListInferenceCapabilities(ctx, &adminv1.ListInferenceCapabilitiesRequest{Operation: commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT})
	if err != nil || len(listed.GetInferenceCapabilities()) != 1 {
		t.Fatalf("listed capabilities = %+v, %v", listed, err)
	}
	got, err := service.GetInferenceCapability(ctx, &adminv1.GetInferenceCapabilityRequest{InferenceCapabilityId: capability.GetInferenceCapability().GetInferenceCapabilityId()})
	if err != nil || got.GetActiveVersion().GetCapability().GetOperation() != commonv1.InferenceOperation_INFERENCE_OPERATION_CHAT {
		t.Fatalf("got capability = %+v, %v", got, err)
	}
	price, err := service.CreateInferencePriceDefinition(ctx, &adminv1.CreateInferencePriceDefinitionRequest{Key: "chat-price", DisplayName: "Chat price", IdempotencyKey: "chat-price", InitialVersion: &adminv1.InferencePriceDefinitionVersion{Currency: "usd", CapabilityVersionIds: []string{capability.GetInitialVersion().GetInferenceCatalogVersionId()}, FixedRequestMicros: 2, InputMicrosPerMillionTokens: 1000, OutputMicrosPerMillionTokens: 2000}})
	if err != nil {
		t.Fatal(err)
	}
	if price.GetInitialVersion().GetPriceDefinition().GetCurrency() != "USD" || len(price.GetInitialVersion().GetResolvedDependencies()) != 1 {
		t.Fatalf("price definition response = %+v", price)
	}
	priced, err := service.GetInferencePriceDefinition(ctx, &adminv1.GetInferencePriceDefinitionRequest{InferencePriceDefinitionId: price.GetInferencePriceDefinition().GetInferencePriceDefinitionId()})
	if err != nil || priced.GetActiveVersion().GetPriceDefinition().GetFixedRequestMicros() != 2 {
		t.Fatalf("got price definition = %+v, %v", priced, err)
	}
	prices, err := service.ListInferencePriceDefinitions(ctx, &adminv1.ListInferencePriceDefinitionsRequest{})
	if err != nil || len(prices.GetInferencePriceDefinitions()) != 1 {
		t.Fatalf("listed price definitions = %+v, %v", prices, err)
	}
}

func TestReplacementInferenceCatalogIdempotentCreate(t *testing.T) {
	ctx := authenticatedContext()
	service := newReplacementInferenceCatalogService(t)
	request := &adminv1.CreateInferenceEndpointRequest{Key: "idempotent", DisplayName: "Idempotent", IdempotencyKey: "same-endpoint", InitialVersion: &adminv1.InferenceEndpointVersion{ConnectorType: "openai-compatible", EndpointUrl: "https://inference.example.test/v1", NetworkClass: commonv1.InferenceNetworkClass_INFERENCE_NETWORK_CLASS_PUBLIC_INTERNET, PrivacyClass: commonv1.InferencePrivacyClass_INFERENCE_PRIVACY_CLASS_THIRD_PARTY}}
	first, err := service.CreateInferenceEndpoint(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	second, err := service.CreateInferenceEndpoint(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if first.GetInferenceEndpoint().GetInferenceEndpointId() != second.GetInferenceEndpoint().GetInferenceEndpointId() || first.GetInitialVersion().GetInferenceCatalogVersionId() != second.GetInitialVersion().GetInferenceCatalogVersionId() {
		t.Fatalf("idempotent response changed: %+v / %+v", first, second)
	}
}
