package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/inference/connectors"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type ExecuteInferenceAttemptInput struct {
	ResourceScope                    inference.ResourceScope
	AttemptID                        string
	Input                            string
	Prompt                           string
	Messages                         []inference.Message
	ImageInputs                      []inference.ImageInput
	Parameters                       inference.Parameters
	BeforeEmbeddingCompletion        func(context.Context, []float64) error
	EmbeddingCompletionFailureReason string
	DeferEmbeddingCompletion         bool
}

type ExecuteInferenceAttemptResult struct {
	Attempt            inference.InferenceAttempt
	ProviderRequestID  string
	Text               string
	JSON               map[string]any
	Embedding          []float64
	Usage              inference.Usage
	DeferredCompletion *CompleteInferenceAttemptInput
}

func (m *Module) ExecuteInferenceAttempt(ctx context.Context, input ExecuteInferenceAttemptInput) (ExecuteInferenceAttemptResult, error) {
	pending, err := m.GetInferenceAttempt(ctx, input.ResourceScope, input.AttemptID)
	if err != nil {
		return ExecuteInferenceAttemptResult{}, err
	}
	embeddingDimensions := 0
	switch inference.Operation(pending.Operation) {
	case inference.OperationEmbeddings:
		embeddingDimensions, err = m.managedEmbeddingDimensions(ctx, pending)
		if err != nil {
			return m.failInferenceAttemptBeforeProvider(context.WithoutCancel(ctx), pending, "route_contract_unavailable", err)
		}
	case inference.OperationChat, inference.OperationSummarize, inference.OperationClassify, inference.OperationImageAnalysis:
	default:
		return m.failInferenceAttemptBeforeProvider(context.WithoutCancel(ctx), pending, "connector_error", fmt.Errorf("unsupported inference operation %q", pending.Operation))
	}
	started, err := m.StartInferenceProviderAttempt(ctx, input.ResourceScope, input.AttemptID)
	if err != nil {
		if !errors.Is(err, ErrInferenceAttemptAlreadyStarted) && started.Attempt.ID != "" {
			reason := "provider_start_fence_failed"
			if started.Attempt.ProviderStartFenced {
				reason = "secret_resolution_failed"
			} else if status.Code(err) == codes.FailedPrecondition {
				reason = managedProviderStartFailureReason(err)
			}
			terminalState := inference.InferenceAttemptFailed
			if reason == "provider_deadline_exhausted" {
				terminalState = inference.InferenceAttemptCancelled
			}
			if completed, completionErr := m.CompleteInferenceAttempt(context.WithoutCancel(ctx), CompleteInferenceAttemptInput{AttemptID: input.AttemptID, State: terminalState, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, ErrorReason: reason}); completionErr == nil {
				started.Attempt = completed
			}
		}
		return ExecuteInferenceAttemptResult{Attempt: started.Attempt}, err
	}
	secret := started.Secret
	defer zeroCredentialBytes(secret)
	attempt := started.Attempt
	m.controlMu.RLock()
	endpointVersion, endpointOK := m.controlState.CatalogVersions[attempt.EndpointVersionID]
	modelVersion, modelOK := m.controlState.CatalogVersions[attempt.ModelVersionID]
	capabilityVersion, capabilityOK := m.controlState.CatalogVersions[attempt.CapabilityVersionID]
	profileVersion, profileOK := m.controlState.ProfileVersions[attempt.ProfileVersionID]
	credentialMetadata, credentialOK := m.controlState.Credentials[attempt.CredentialID]
	m.controlMu.RUnlock()
	if !endpointOK || !modelOK || !capabilityOK || !profileOK || endpointVersion.Endpoint == nil || modelVersion.Model == nil || capabilityVersion.Capability == nil {
		return m.failInferenceAttemptBeforeProvider(context.WithoutCancel(ctx), attempt, "connector_error", errors.New("inference route contracts are unavailable"))
	}
	connectorType := inference.ConnectorType(endpointVersion.Endpoint.ConnectorType)
	connector := m.connector(connectorType)
	if connector == nil {
		return m.failInferenceAttemptBeforeProvider(context.WithoutCancel(ctx), attempt, "connector_error", fmt.Errorf("connector %q is not registered", connectorType))
	}
	endpointID, _ := uuid.Parse(endpointVersion.ID)
	modelID, _ := uuid.Parse(modelVersion.ID)
	capabilityID, _ := uuid.Parse(capabilityVersion.ID)
	endpoint := inference.Endpoint{ID: endpointID, ConnectorType: connectorType, BaseURL: endpointVersion.Endpoint.EndpointURL, NetworkClass: inference.NetworkClass(strings.ToLower(endpointVersion.Endpoint.NetworkClass)), PrivacyClass: inference.PrivacyClass(strings.ToLower(endpointVersion.Endpoint.PrivacyClass)), Enabled: true}
	model := inference.Model{ID: modelID, Kind: inference.ModelKind(strings.ToLower(modelVersion.Model.Kind)), ProviderModelName: modelVersion.Model.ProviderModelName, MaxOutputTokens: int(modelVersion.Model.MaximumOutputTokens), EmbeddingDims: embeddingDimensions, Enabled: true}
	capability := inference.Capability{ID: capabilityID, EndpointID: endpointID, ModelID: modelID, Operation: inference.Operation(capabilityVersion.Capability.Operation), SupportsJSONMode: capabilityVersion.Capability.SupportsJSONMode, SupportsToolCalls: capabilityVersion.Capability.SupportsToolCalls, BatchingMode: inference.BatchingMode(strings.ToLower(capabilityVersion.Capability.BatchingMode)), MaxBatchItems: int(capabilityVersion.Capability.MaximumBatchItems), MaxInputTokens: int(capabilityVersion.Capability.MaximumInputTokens), MaxOutputTokens: int(capabilityVersion.Capability.MaximumOutputTokens), Enabled: true}
	credential := inference.Credential{EndpointID: endpointID, AuthType: inference.CredentialAuthNone, Status: inference.CredentialStatusActive}
	if attempt.CredentialID != "" {
		if !credentialOK {
			return m.failInferenceAttemptBeforeProvider(context.WithoutCancel(ctx), attempt, "secret_resolution_failed", errors.New("inference credential metadata is unavailable"))
		}
		credentialID, _ := uuid.Parse(credentialMetadata.ID)
		credential.ID = credentialID
		credential.AuthType = credentialMetadata.AuthType
	}
	providerCtx := ctx
	cancel := func() {}
	if !attempt.ReservedUntil.IsZero() {
		providerCtx, cancel = context.WithDeadline(ctx, attempt.ReservedUntil)
	}
	defer cancel()
	if err := providerCtx.Err(); err != nil {
		return m.failInferenceAttemptBeforeProvider(context.WithoutCancel(ctx), attempt, "provider_deadline_exhausted", err)
	}
	providerStarted := time.Now().UTC()
	var response connectorResponse
	switch inference.Operation(attempt.Operation) {
	case inference.OperationEmbeddings:
		result, invokeErr := connector.Embed(providerCtx, connectors.EmbeddingRequest{Endpoint: endpoint, Model: model, Capability: capability, Credential: credential, Secret: string(secret), Input: input.Input})
		embedding := result.Vector
		if invokeErr == nil {
			invokeErr = validateEmbeddingResponse(embedding, model.EmbeddingDims)
		}
		if invokeErr != nil {
			embedding = nil
		}
		response = connectorResponse{ProviderRequestID: result.ProviderRequestID, Embedding: embedding, Usage: result.Usage}
		err = invokeErr
	case inference.OperationChat, inference.OperationSummarize, inference.OperationClassify, inference.OperationImageAnalysis:
		messages := managedExecutionMessages(input)
		parameters := mergeParameters(managedDefaultParameters(profileVersion.DefaultParameters), input.Parameters)
		parameters.MaxOutputTokens = int(attempt.ReservedOutputTokens)
		result, invokeErr := connector.Chat(providerCtx, connectors.ChatRequest{Endpoint: endpoint, Model: model, Capability: capability, Credential: credential, Secret: string(secret), Messages: messages, Parameters: parameters})
		response = connectorResponse{ProviderRequestID: result.ProviderRequestID, Text: result.Text, JSON: result.JSON, Usage: result.Usage}
		err = invokeErr
	default:
		err = fmt.Errorf("unsupported inference operation %q", attempt.Operation)
	}
	providerCompleted := time.Now().UTC()
	m.observeProviderRequest(inference.Operation(attempt.Operation), err)
	if err == nil && inference.Operation(attempt.Operation) == inference.OperationEmbeddings && input.BeforeEmbeddingCompletion != nil {
		if persistErr := input.BeforeEmbeddingCompletion(ctx, append([]float64(nil), response.Embedding...)); persistErr != nil {
			completion := managedInferencePersistenceFailureCompletion(attempt, connectorType, response, providerStarted, providerCompleted, input.EmbeddingCompletionFailureReason)
			completed, completionErr := m.CompleteInferenceAttempt(context.WithoutCancel(ctx), completion)
			if completed.ID == "" {
				completed = attempt
			}
			out := ExecuteInferenceAttemptResult{Attempt: completed, ProviderRequestID: response.ProviderRequestID, Usage: response.Usage}
			if completionErr != nil {
				return out, errors.Join(persistErr, completionErr)
			}
			return out, persistErr
		}
	}
	completion := managedInferenceAttemptCompletion(attempt, connectorType, response, err, providerStarted, providerCompleted)
	if input.DeferEmbeddingCompletion && err == nil && inference.Operation(attempt.Operation) == inference.OperationEmbeddings {
		return ExecuteInferenceAttemptResult{
			Attempt: attempt, ProviderRequestID: response.ProviderRequestID, Embedding: response.Embedding,
			Usage: response.Usage, DeferredCompletion: &completion,
		}, nil
	}
	completed, completionErr := m.CompleteInferenceAttempt(context.WithoutCancel(ctx), completion)
	if completed.ID == "" {
		completed = attempt
	}
	out := ExecuteInferenceAttemptResult{Attempt: completed, ProviderRequestID: response.ProviderRequestID, Text: response.Text, JSON: response.JSON, Embedding: response.Embedding, Usage: response.Usage}
	if completionErr != nil {
		if err != nil {
			return out, errors.Join(err, completionErr)
		}
		return out, completionErr
	}
	return out, err
}

func (m *Module) managedEmbeddingDimensions(ctx context.Context, attempt inference.InferenceAttempt) (int, error) {
	m.controlMu.RLock()
	profile, ok := m.controlState.ProfileVersions[attempt.ProfileVersionID]
	m.controlMu.RUnlock()
	if !ok || profile.Scope != attempt.ResourceScope || profile.Operation != string(inference.OperationEmbeddings) || profile.EmbeddingTypeID == "" || profile.EmbeddingTypeFingerprint == "" {
		return 0, status.Error(codes.FailedPrecondition, "managed embedding profile type contract is unavailable")
	}
	resolver := m.embeddingTypeResolver()
	if resolver == nil {
		return 0, status.Error(codes.FailedPrecondition, "embedding type authority is unavailable")
	}
	item, err := resolver.GetEmbeddingType(ctx, catalogmodel.EmbeddingTypeID(profile.EmbeddingTypeID))
	if err != nil {
		return 0, status.Error(codes.FailedPrecondition, "embedding type authority could not resolve the profile contract")
	}
	if item.StructuralFingerprint != profile.EmbeddingTypeFingerprint || item.Dimensions == 0 || (item.Lifecycle != catalogmodel.LifecycleActive && item.Lifecycle != catalogmodel.LifecycleDeprecated) {
		return 0, status.Error(codes.FailedPrecondition, "managed embedding profile type contract changed")
	}
	return int(item.Dimensions), nil
}

func managedProviderStartFailureReason(err error) string {
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "reservation expired") {
		return "provider_deadline_exhausted"
	}
	if strings.Contains(message, "authorization") || strings.Contains(message, "credential") || strings.Contains(message, "grant") || strings.Contains(message, "policy") || strings.Contains(message, "profile") || strings.Contains(message, "endpoint") {
		return "authorization_revoked"
	}
	return "provider_start_fence_failed"
}

func (m *Module) failInferenceAttemptBeforeProvider(ctx context.Context, attempt inference.InferenceAttempt, reason string, cause error) (ExecuteInferenceAttemptResult, error) {
	completed, completionErr := m.CompleteInferenceAttempt(ctx, CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: inference.InferenceAttemptFailed, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, ErrorReason: reason})
	out := ExecuteInferenceAttemptResult{Attempt: completed}
	if completionErr != nil {
		return out, errors.Join(cause, completionErr)
	}
	return out, cause
}

func managedInferencePersistenceFailureCompletion(attempt inference.InferenceAttempt, connectorType inference.ConnectorType, response connectorResponse, started, completed time.Time, reason string) CompleteInferenceAttemptInput {
	providerMillis := completed.Sub(started).Milliseconds()
	if providerMillis <= 0 {
		providerMillis = 1
	}
	tokenSource := strings.ToLower(strings.TrimSpace(response.Usage.TokenCountSource))
	if connectorType == inference.ConnectorFake && tokenSource == "estimated" {
		tokenSource = "deterministic"
	} else if tokenSource != "provider_reported" {
		tokenSource = "unavailable"
	}
	reason = managedEmbeddingCompletionFailureReason(reason)
	return CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: inference.InferenceAttemptFailed, UsageKnown: budgetUsageKnown(response.Usage, connectorType, inference.Operation(attempt.Operation)), OutcomeKnown: true, ProviderDurationKnown: true, InputTokens: response.Usage.InputTokens, OutputTokens: response.Usage.OutputTokens, ProviderMillis: providerMillis, ProviderRequestID: response.ProviderRequestID, ErrorReason: reason, TokenCountSource: tokenSource}
}

func managedInferenceAttemptCompletion(attempt inference.InferenceAttempt, connectorType inference.ConnectorType, response connectorResponse, providerErr error, started, completed time.Time) CompleteInferenceAttemptInput {
	state := inference.InferenceAttemptSucceeded
	reason := "succeeded"
	outcomeKnown := true
	if providerErr != nil {
		state = inference.InferenceAttemptFailed
		reason = budgetOutcome(providerErr)
		var connectorErr connectors.ConnectorError
		outcomeKnown = errors.As(providerErr, &connectorErr) && (connectorErr.StatusCode > 0 || connectorErr.Code == "invalid_embedding" || connectorErr.Code == "invalid_embedding_dimensions")
		if !outcomeKnown {
			state = inference.InferenceAttemptAmbiguous
			reason = "provider_outcome_ambiguous"
		}
	}
	usageKnown := budgetUsageKnown(response.Usage, connectorType, inference.Operation(attempt.Operation)) && outcomeKnown
	providerMillis := completed.Sub(started).Milliseconds()
	if providerMillis <= 0 {
		providerMillis = 1
	}
	tokenSource := strings.ToLower(strings.TrimSpace(response.Usage.TokenCountSource))
	if connectorType == inference.ConnectorFake && tokenSource == "estimated" {
		tokenSource = "deterministic"
	} else if tokenSource != "provider_reported" {
		tokenSource = "unavailable"
	}
	return CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: state, UsageKnown: usageKnown, OutcomeKnown: outcomeKnown, ProviderDurationKnown: outcomeKnown, InputTokens: response.Usage.InputTokens, OutputTokens: response.Usage.OutputTokens, ProviderMillis: providerMillis, ProviderRequestID: response.ProviderRequestID, ErrorReason: reason, TokenCountSource: tokenSource}
}

func managedExecutionMessages(input ExecuteInferenceAttemptInput) []inference.Message {
	req := struct {
		Messages    []inference.Message
		ImageInputs []inference.ImageInput
		Prompt      string
		Input       string
	}{Messages: input.Messages, ImageInputs: input.ImageInputs, Prompt: input.Prompt, Input: input.Input}
	messages := make([]inference.Message, 0, len(req.Messages)+2)
	if len(req.Messages) > 0 {
		for _, message := range req.Messages {
			cloned := message
			cloned.Parts = cloneMessageParts(message.Parts)
			messages = append(messages, cloned)
		}
		return appendImagesToUserMessage(messages, req.ImageInputs)
	}
	if strings.TrimSpace(req.Prompt) != "" {
		messages = append(messages, inference.Message{Role: "system", Content: req.Prompt})
	}
	if strings.TrimSpace(req.Input) != "" || len(req.ImageInputs) > 0 {
		message := inference.Message{Role: "user", Content: req.Input}
		if len(req.ImageInputs) > 0 {
			message.Content = ""
			if strings.TrimSpace(req.Input) != "" {
				message.Parts = append(message.Parts, inference.MessagePart{Type: "text", Text: req.Input})
			}
			message.Parts = append(message.Parts, imageMessageParts(req.ImageInputs)...)
		}
		messages = append(messages, message)
	}
	return messages
}
