package admin

import (
	"context"
	"encoding/hex"
	"strings"
	"time"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	daemoninference "github.com/myceldb/mycel/internal/inference/service"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *AdminInferenceService) GetInferenceAttempt(ctx context.Context, req *adminv1.GetInferenceAttemptRequest) (*adminv1.GetInferenceAttemptResponse, error) {
	authority, scope, err := s.inferenceAttemptAuthority(ctx, req.GetScope())
	if err != nil {
		return nil, err
	}
	item, err := authority.GetInferenceAttempt(ctx, scope, req.GetInferenceAttemptId())
	if err != nil {
		return nil, err
	}
	return &adminv1.GetInferenceAttemptResponse{Attempt: inferenceAttemptToProto(item)}, nil
}

func (s *AdminInferenceService) ListInferenceAttempts(ctx context.Context, req *adminv1.ListInferenceAttemptsRequest) (*adminv1.ListInferenceAttemptsResponse, error) {
	authority, scope, err := s.inferenceAttemptAuthority(ctx, req.GetScope())
	if err != nil {
		return nil, err
	}
	items, err := authority.ListInferenceAttempts(ctx, scope)
	if err != nil {
		return nil, err
	}
	states := map[domaininference.InferenceAttemptState]bool{}
	for _, value := range req.GetState() {
		if mapped := inferenceAttemptStateFromProto(value); mapped != "" {
			states[mapped] = true
		}
	}
	start, end := inferenceAuthorizationTimeFromProto(req.GetCreateTimeAtOrAfter()), inferenceAuthorizationTimeFromProto(req.GetCreateTimeBefore())
	filtered := items[:0]
	for _, item := range items {
		if len(states) > 0 && !states[item.State] {
			continue
		}
		if req.GetInferenceProfileVersionId() != "" && item.ProfileVersionID != req.GetInferenceProfileVersionId() {
			continue
		}
		if req.GetRequestId() != "" && item.RequestID != req.GetRequestId() {
			continue
		}
		if !start.IsZero() && item.AdmittedTime.Before(start) {
			continue
		}
		if !end.IsZero() && !item.AdmittedTime.Before(end) {
			continue
		}
		filtered = append(filtered, item)
	}
	page, next, err := paginateAdminInference(filtered, int(req.GetPageSize()), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	response := &adminv1.ListInferenceAttemptsResponse{NextPageToken: next}
	for _, item := range page {
		response.Attempts = append(response.Attempts, inferenceAttemptToProto(item))
	}
	return response, nil
}

func (s *AdminInferenceService) WatchInferenceAttempts(req *adminv1.WatchInferenceAttemptsRequest, stream grpc.ServerStreamingServer[adminv1.WatchInferenceAttemptsResponse]) error {
	ctx := stream.Context()
	authority, scope, err := s.inferenceAttemptAuthority(ctx, req.GetScope())
	if err != nil {
		return err
	}
	states := map[domaininference.InferenceAttemptState]bool{}
	for _, value := range req.GetState() {
		if mapped := inferenceAttemptStateFromProto(value); mapped != "" {
			states[mapped] = true
		}
	}
	sequence := uint64(0)
	if raw := req.GetCursor(); raw != nil {
		cursor := daemoninference.InferenceAttemptWatchCursor{Sequence: raw.GetSequence(), Token: hex.EncodeToString(raw.GetToken()), ExpireTime: inferenceAuthorizationTimeFromProto(raw.GetExpireTime())}
		if err := authority.ValidateInferenceAttemptWatchCursor(scope, cursor, time.Now().UTC()); err != nil {
			return err
		}
		sequence = cursor.Sequence
	}
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		events, err := authority.ListInferenceAttemptEvents(ctx, scope, sequence)
		if err != nil {
			return err
		}
		for _, event := range events {
			sequence = event.Sequence
			if len(states) > 0 && !states[event.State] {
				continue
			}
			cursor, err := authority.NewInferenceAttemptWatchCursor(scope, sequence, time.Now().UTC())
			if err != nil {
				return err
			}
			if err := stream.Send(&adminv1.WatchInferenceAttemptsResponse{Attempt: inferenceAttemptToProto(event.Attempt), Cursor: inferenceAttemptWatchCursorToProto(cursor)}); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (s *AdminInferenceService) inferenceAttemptAuthority(ctx context.Context, rawScope *commonv1.ResourceScope) (InferenceAttemptAuthority, domaininference.ResourceScope, error) {
	authority, ok := s.inference.(InferenceAttemptAuthority)
	if !ok || authority == nil {
		return nil, domaininference.ResourceScope{}, status.Error(codes.FailedPrecondition, "replacement inference attempt authority is unavailable")
	}
	scope, access, err := inferenceResourceScopeFromProto(rawScope)
	if err != nil {
		return nil, domaininference.ResourceScope{}, err
	}
	if _, err := s.requireInferenceCapability(ctx, capInferenceAttemptRead, access); err != nil {
		return nil, domaininference.ResourceScope{}, err
	}
	return authority, scope, nil
}

func inferenceAttemptToProto(item domaininference.InferenceAttempt) *adminv1.InferenceAttempt {
	errorReason := item.ErrorReason
	evidence := copyCatalogStringMap(item.SanitizedEvidence)
	if item.ErrorReason == "reservation_exceeded" {
		if evidence == nil {
			evidence = map[string]string{}
		}
		evidence["reservation_classification"] = "reservation_exceeded"
		if providerOutcome, ok := publicInferenceAttemptProviderOutcome(evidence["outcome_class"]); ok {
			errorReason = providerOutcome
		}
	}
	return &adminv1.InferenceAttempt{InferenceAttemptId: item.ID, RequestId: item.RequestID, DuplicateOfAttemptId: item.DuplicateOfAttemptID, ResourceScope: inferenceScopeToProto(item.ResourceScope), WorkloadScope: inferenceWorkloadScopeToProto(item.WorkloadScope), Operation: operationToProto(item.Operation), UsageMode: workloadModesToProto([]domaininference.WorkloadMode{item.UsageMode})[0], State: inferenceAttemptStateToProto(item.State), InferenceProfileVersionId: item.ProfileVersionID, EndpointVersionId: item.EndpointVersionID, ModelVersionId: item.ModelVersionID, CapabilityVersionId: item.CapabilityVersionID, InferenceCredentialId: item.CredentialID, CredentialGrantId: item.CredentialGrantID, AuthorizationPolicyId: item.AuthorizationPolicyID, BudgetPolicyVersionId: item.BudgetPolicyVersionID, BudgetReservationId: item.BudgetReservationID, PriceDefinitionVersionId: item.PriceDefinitionVersionID, ReservedCostMicros: item.ReservedCostMicros, Sequence: item.Sequence, ProviderStartFenced: item.ProviderStartFenced, UsageKnown: item.UsageKnown, OutcomeKnown: item.OutcomeKnown, ProviderDurationKnown: item.ProviderDurationKnown, InputTokens: item.InputTokens, OutputTokens: item.OutputTokens, ProviderMillis: item.ProviderMillis, ChargedCostMicros: item.ChargedCostMicros, ProviderRequestId: item.ProviderRequestID, ErrorReason: errorReason, SanitizedEvidence: evidence, AuthorizationRevision: digestBytes(item.AuthorizationRevisionToken), AdmittedTime: timestamppb.New(item.AdmittedTime), ProviderStartTime: timestampOrNil(item.ProviderStartTime), CompletedTime: timestampOrNil(item.CompletedTime), UpdateTime: timestamppb.New(item.UpdateTime)}
}

func publicInferenceAttemptProviderOutcome(value string) (string, bool) {
	switch value {
	case "cancelled", "provider_not_started", "provider_outcome_ambiguous", "authorization_revoked", "authorization_fence_failed", "provider_start_fence_failed", "secret_resolution_failed", "provider_deadline_exhausted", "provider_transport_error", "provider_rate_limited", "provider_unavailable", "provider_rejected", "route_contract_unavailable", "connector_error", "invalid_provider_response", "result_persistence_failed":
		return value, true
	default:
		return "", false
	}
}

func inferenceAttemptStateFromProto(value commonv1.InferenceAttemptState) domaininference.InferenceAttemptState {
	if value == commonv1.InferenceAttemptState_INFERENCE_ATTEMPT_STATE_UNSPECIFIED {
		return ""
	}
	name := value.String()
	if !strings.HasPrefix(name, "INFERENCE_ATTEMPT_STATE_") {
		return ""
	}
	return domaininference.InferenceAttemptState(strings.TrimPrefix(name, "INFERENCE_ATTEMPT_STATE_"))
}

func inferenceAttemptStateToProto(value domaininference.InferenceAttemptState) commonv1.InferenceAttemptState {
	return commonv1.InferenceAttemptState(commonv1.InferenceAttemptState_value["INFERENCE_ATTEMPT_STATE_"+string(value)])
}

func inferenceAttemptWatchCursorToProto(value daemoninference.InferenceAttemptWatchCursor) *adminv1.InferenceAttemptWatchCursor {
	return &adminv1.InferenceAttemptWatchCursor{Sequence: value.Sequence, Token: digestBytes(value.Token), ExpireTime: timestamppb.New(value.ExpireTime)}
}
