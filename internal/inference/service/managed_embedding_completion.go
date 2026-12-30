package service

import (
	"context"
	"strings"
	"time"

	"github.com/google/uuid"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// CompleteManagedEmbeddingAttempt publishes the terminal attempt and usage
// record only after the originating node has completed its durable embedding
// set callback. The receipt is returned only by a leader-side deferred invoke.
func (m *Module) CompleteManagedEmbeddingAttempt(ctx context.Context, request inferenceruntime.ManagedEmbeddingCompletionRequest) (domaininference.InferenceAttempt, domaininference.UsageEvent, error) {
	receipt := request.Receipt
	attemptID := strings.TrimSpace(receipt.AttemptID)
	parsedAttemptID, err := uuid.Parse(attemptID)
	if err != nil || strings.TrimSpace(receipt.RequestID) == "" || strings.TrimSpace(receipt.ResourceScope.SpaceID) == "" {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.InvalidArgument, "managed embedding completion receipt is invalid")
	}
	if receipt.UsageEvent.ID != parsedAttemptID || receipt.UsageEvent.RequestID != receipt.RequestID || receipt.UsageEvent.SpaceID != receipt.ResourceScope.SpaceID || receipt.UsageEvent.DomainID != receipt.ResourceScope.DomainID || receipt.UsageEvent.Operation != domaininference.OperationEmbeddings || receipt.UsageEvent.Status != domaininference.UsageStatusSucceeded || receipt.UsageEvent.ProviderRequestID != receipt.ProviderRequestID {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.InvalidArgument, "managed embedding completion receipt does not match its usage record")
	}

	attempt, err := m.GetInferenceAttempt(ctx, receipt.ResourceScope, attemptID)
	if err != nil {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, err
	}
	if attempt.RequestID != receipt.RequestID || attempt.Operation != string(domaininference.OperationEmbeddings) || !attempt.ProviderStartFenced {
		return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.FailedPrecondition, "managed embedding completion does not match the provider-started attempt")
	}

	state := domaininference.InferenceAttemptSucceeded
	errorReason := "succeeded"
	usageStatus := domaininference.UsageStatusSucceeded
	if !request.Succeeded {
		state = domaininference.InferenceAttemptFailed
		usageStatus = domaininference.UsageStatusFailed
		errorReason = managedEmbeddingCompletionFailureReason(request.FailureReason)
	}
	if attempt.State == domaininference.InferenceAttemptSucceeded || attempt.State == domaininference.InferenceAttemptFailed {
		if attempt.State != state && !(attempt.State == domaininference.InferenceAttemptFailed && attempt.ErrorReason == "reservation_exceeded") {
			return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.FailedPrecondition, "managed embedding attempt already has a different terminal outcome")
		}
		if attempt.ProviderRequestID != receipt.ProviderRequestID || attempt.InputTokens != receipt.InputTokens || attempt.OutputTokens != receipt.OutputTokens || attempt.ProviderMillis != receipt.ProviderMillis || (attempt.ErrorReason != errorReason && attempt.ErrorReason != "reservation_exceeded") {
			return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.FailedPrecondition, "managed embedding attempt already has a different provider result")
		}
	} else {
		if attempt.State != domaininference.InferenceAttemptProviderStarted {
			return domaininference.InferenceAttempt{}, domaininference.UsageEvent{}, status.Error(codes.FailedPrecondition, "managed embedding attempt is not awaiting durable result completion")
		}
		completed, completeErr := m.CompleteInferenceAttempt(ctx, CompleteInferenceAttemptInput{
			AttemptID: attemptID, State: state, UsageKnown: receipt.UsageKnown, OutcomeKnown: true,
			ProviderDurationKnown: true, InputTokens: receipt.InputTokens, OutputTokens: receipt.OutputTokens,
			ProviderMillis: receipt.ProviderMillis, ProviderRequestID: receipt.ProviderRequestID,
			ErrorReason: errorReason, TokenCountSource: receipt.TokenCountSource,
		})
		if completeErr != nil && !(completed.State == domaininference.InferenceAttemptFailed && completed.ErrorReason == "reservation_exceeded") {
			return completed, domaininference.UsageEvent{}, completeErr
		}
		attempt = completed
	}
	if attempt.ErrorReason == "reservation_exceeded" {
		state = domaininference.InferenceAttemptFailed
		usageStatus = domaininference.UsageStatusFailed
		errorReason = attempt.ErrorReason
	}

	event := receipt.UsageEvent
	event.ID = parsedAttemptID
	event.RequestID = attempt.RequestID
	event.Operation = domaininference.Operation(attempt.Operation)
	event.Status = usageStatus
	event.ProviderRequestID = receipt.ProviderRequestID
	event.InputTokens = receipt.InputTokens
	event.OutputTokens = receipt.OutputTokens
	event.ErrorCode = ""
	event.ErrorMessage = ""
	if usageStatus == domaininference.UsageStatusFailed {
		event.ErrorCode = safeUsageCategory(errorReason)
		event.ErrorMessage = safeUsageErrorMessage(event.ErrorCode, errorReason)
	}
	event.Metadata = nil
	if source := safeTokenCountSource(receipt.TokenCountSource); source != "" {
		event.Metadata = map[string]any{"token_count_source": source}
	}
	event.CompletedAt = time.Now().UTC()
	if !event.StartedAt.IsZero() {
		event.LatencyMillis = event.CompletedAt.Sub(event.StartedAt).Milliseconds()
	}
	stored, err := m.UsageLedger().AppendUsageEvent(ctx, event)
	if err != nil {
		return attempt, domaininference.UsageEvent{}, err
	}
	return attempt, stored, nil
}

func managedEmbeddingCompletionFailureReason(reason string) string {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "invalid_provider_response":
		return "invalid_provider_response"
	case "result_persistence_failed":
		return "result_persistence_failed"
	default:
		return "result_persistence_failed"
	}
}
