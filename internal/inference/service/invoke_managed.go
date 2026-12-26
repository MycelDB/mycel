package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var managedInferenceAttemptNamespace = uuid.MustParse("70c64fde-8225-5b0d-b793-e0c64eb1a802")
var managedInferenceRequestNamespace = uuid.MustParse("19d33b78-89d8-5aa8-a6a0-c247ca231ea0")

func (m *Module) logManagedInferenceStageFailure(stage string, err error) {
	if m == nil || m.logger == nil || err == nil {
		return
	}
	category := "operation_failed"
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		category = "deadline_exceeded"
	case errors.Is(err, context.Canceled):
		category = "canceled"
	default:
		switch status.Code(err) {
		case codes.InvalidArgument:
			category = "invalid_argument"
		case codes.Unauthenticated:
			category = "unauthenticated"
		case codes.PermissionDenied:
			category = "permission_denied"
		case codes.NotFound:
			category = "not_found"
		case codes.AlreadyExists:
			category = "already_exists"
		case codes.FailedPrecondition:
			category = "failed_precondition"
		case codes.Aborted:
			category = "conflict"
		case codes.ResourceExhausted:
			category = "resource_exhausted"
		case codes.Unavailable:
			category = "unavailable"
		case codes.Internal:
			category = "internal"
		}
	}
	m.logger.Warn("managed_inference_stage_failed", "stage", stage, "category", category)
}

func (m *Module) logManagedInferenceAdmissionFailure(input AdmitInferenceAttemptInput, err error) {
	if m == nil || m.logger == nil || err == nil {
		return
	}
	m.logManagedInferenceStageFailure("attempt_admission", err)
	// Emit the allowlisted reason separately so no server-generated error text is logged.
	m.logger.Warn("managed_inference_admission_validation", "reason", managedInferenceAdmissionFailureReason(input, err))
}

func managedInferenceAdmissionFailureReason(input AdmitInferenceAttemptInput, err error) string {
	if status.Code(err) != codes.InvalidArgument {
		var denied InferenceAttemptAdmissionError
		if errors.As(err, &denied) {
			return managedInferenceAdmissionDenialReason(denied.Reason)
		}
		return ""
	}
	message := status.Convert(err).Message()
	switch message {
	case "inference authorization references must be UUIDs":
		references := []struct {
			name     string
			value    string
			required bool
		}{
			{name: "attempt_id_invalid", value: input.AttemptID, required: true},
			{name: "request_id_invalid", value: input.RequestID, required: true},
			{name: "profile_version_id_invalid", value: input.ProfileVersionID, required: true},
			{name: "on_behalf_principal_id_invalid", value: input.OnBehalfOfPrincipalID},
			{name: "definition_version_id_invalid", value: input.WorkloadScope.DefinitionVersionID},
			{name: "procedure_id_invalid", value: input.WorkloadScope.ProcedureID},
			{name: "automation_id_invalid", value: input.WorkloadScope.AutomationID},
			{name: "invocation_id_invalid", value: input.WorkloadScope.InvocationID},
			{name: "run_id_invalid", value: input.WorkloadScope.RunID},
		}
		for _, reference := range references {
			if !reference.required && strings.TrimSpace(reference.value) == "" {
				continue
			}
			if _, parseErr := uuid.Parse(strings.TrimSpace(reference.value)); parseErr != nil {
				return reference.name
			}
		}
		return "uuid_reference_unclassified"
	case "inference actor principal must be a UUID or the built-in automation principal":
		return "actor_principal_invalid"
	case "inference resource scope space_id must be a UUID", "inference resource scope domain_id must be a UUID", "domain-scoped inference resources require space_id":
		return "resource_scope_invalid"
	case "inference attempt workload principal must equal the actor principal":
		return "workload_actor_mismatch"
	case "inference attempt reservation is invalid":
		return "reservation_invalid"
	case "inference attempt preflight denial reason is invalid":
		return "preflight_denial_invalid"
	case "inference attempt data class is invalid":
		return "data_class_invalid"
	case "inference attempt admission is required":
		return "admission_missing"
	default:
		return "invalid_argument_other"
	}
}

var managedInferenceAdmissionDenialReasons = map[string]struct{}{
	"profile_version_unavailable": {}, "profile_operation_or_usage_mode_mismatch": {}, "budget_policy_required": {},
	"budget_policy_unavailable": {}, "profile_attempt_limit_exhausted": {}, "ambiguous_retry_not_allowed": {},
	"route_target_unavailable": {}, "route_priority_invalid": {}, "route_target_not_failover_eligible": {},
	"route_contract_unavailable": {}, "route_capability_limit_exceeded": {}, "credential_unavailable": {},
	"credential_grant_unavailable": {}, "budget_policy_incompatible": {}, "batch_limit_exceeded": {},
	"invalid_reservation": {}, "input_tokens_per_request_exceeded": {}, "output_tokens_per_request_exceeded": {},
	"provider_time_per_request_exceeded": {}, "request_limit_exhausted": {}, "attempt_limit_exhausted": {},
	"retry_limit_exhausted": {}, "concurrency_limit_exhausted": {}, "input_token_limit_exhausted": {},
	"output_token_limit_exhausted": {}, "provider_time_limit_exhausted": {}, "cost_limit_exhausted": {},
	"authorization_policy_unavailable": {}, "authorization_policy_denied": {},
	"authorization_policy_requires_local_endpoint": {}, "authorization_policy_disallows_third_party": {},
	"authorization_policy_privacy_class_denied": {}, "authorization_policy_input_token_limit": {},
	"authorization_policy_output_token_limit": {}, "authorization_policy_request_limit": {},
	"credential_revoked": {}, "credential_grant_revoked": {},
}

func managedInferenceAdmissionDenialReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if _, ok := managedInferenceAdmissionDenialReasons[reason]; ok {
		return reason
	}
	return "admission_denial_other"
}

func (m *Module) ensureLinearizableControlPlaneReplicaRead(ctx context.Context) error {
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups == nil {
		return nil
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 {
		return status.Error(codes.Unavailable, "inference control-plane system group is unavailable")
	}
	if _, err := group.LinearizableReplicaRead(ctx); err != nil {
		return status.Error(codes.Unavailable, "inference control-plane linearizable replica read is unavailable")
	}
	return nil
}

func (m *Module) IsManagedProfileVersion(ctx context.Context, ref string) (bool, error) {
	if _, ok := m.localManagedProfileVersionRef(ref); !ok {
		return false, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return false, err
	}
	_, ok := m.localManagedProfileVersionRef(ref)
	return ok, nil
}

func (m *Module) localManagedProfileVersionRef(ref string) (string, bool) {
	ref = strings.TrimSpace(ref)
	if ref == "" {
		return "", false
	}
	m.controlMu.RLock()
	_, ok := m.controlState.ProfileVersions[ref]
	m.controlMu.RUnlock()
	return ref, ok
}

func (m *Module) managedProfileVersionForInvoke(ctx context.Context, req inferenceruntime.InvokeRequest) (string, bool, error) {
	explicit := strings.TrimSpace(req.ManagedProfileVersionID)
	candidate := explicit
	if candidate == "" {
		candidate = strings.TrimSpace(req.Resolve.ProfileRef)
	}
	if candidate != "" {
		if _, ok := m.localManagedProfileVersionRef(candidate); ok {
			if err := m.ensureLinearizableControlPlaneReplicaRead(ctx); err != nil {
				return "", false, err
			}
			m.controlMu.RLock()
			_, ok := m.controlState.ProfileVersions[candidate]
			m.controlMu.RUnlock()
			if !ok {
				return "", false, status.Error(codes.NotFound, "managed inference profile version not found")
			}
			return candidate, true, nil
		}
		if explicit != "" {
			return "", false, status.Error(codes.NotFound, "managed inference profile version not found")
		}
	}
	if req.Resolve.ProfileID != uuid.Nil {
		return m.managedActiveProfileVersionForRoot(ctx, req.Resolve.ProfileID.String())
	}
	return "", false, nil
}

func (m *Module) managedActiveProfileVersionForRoot(ctx context.Context, profileID string) (string, bool, error) {
	profileID = strings.TrimSpace(profileID)
	if profileID == "" {
		return "", false, nil
	}
	m.controlMu.RLock()
	_, found := m.controlState.Profiles[profileID]
	m.controlMu.RUnlock()
	if !found {
		return "", false, nil
	}
	if err := m.ensureLinearizableControlPlaneReplicaRead(ctx); err != nil {
		return "", true, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	profile, found := m.controlState.Profiles[profileID]
	if !found {
		return "", true, status.Error(codes.NotFound, "managed inference profile not found")
	}
	versionID := strings.TrimSpace(profile.ActiveVersionID)
	if versionID == "" {
		return "", true, status.Error(codes.FailedPrecondition, "managed inference profile has no active version")
	}
	version, found := m.controlState.ProfileVersions[versionID]
	if !found || version.ProfileID != profile.ID || version.Scope != profile.Scope {
		return "", true, status.Error(codes.FailedPrecondition, "managed inference profile active version is unavailable")
	}
	return versionID, true, nil
}

func (m *Module) invokeManagedInference(ctx context.Context, req inferenceruntime.InvokeRequest, profileVersionID string, started time.Time) (inferenceruntime.InvokeResponse, error) {
	plan, err := m.planManagedInferenceInvocation(ctx, req, profileVersionID)
	if err != nil {
		m.logManagedInferenceStageFailure("invocation_planning", err)
		return inferenceruntime.InvokeResponse{}, err
	}
	attempt, _, admissionErr := m.AdmitInferenceAttempt(ctx, plan.Admission)
	if admissionErr != nil {
		m.logManagedInferenceAdmissionFailure(plan.Admission, admissionErr)
		if !errors.Is(admissionErr, ErrInferenceAttemptDenied) {
			return inferenceruntime.InvokeResponse{}, admissionErr
		}
	}
	authorizationAllowed := admissionErr == nil || managedAdmissionBudgetDenial(attempt.ErrorReason)
	resolved, resolveErr := m.managedResolveResultForAttempt(ctx, req.Resolve, attempt, authorizationAllowed)
	if resolveErr != nil {
		m.logManagedInferenceStageFailure("attempt_authorization", resolveErr)
		if admissionErr == nil && attempt.ID != "" {
			_, _ = m.CompleteInferenceAttempt(context.WithoutCancel(ctx), CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: domaininference.InferenceAttemptFailed, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, ErrorReason: "authorization_fence_failed"})
		}
		return inferenceruntime.InvokeResponse{}, resolveErr
	}
	if admissionErr != nil {
		errorCode := "inference_denied"
		if authorizationAllowed {
			errorCode = "budget_denied"
		}
		usageEvent, appendErr := m.appendUsage(context.WithoutCancel(ctx), req, resolved, domaininference.Usage{}, "", domaininference.UsageStatusDenied, errorCode, attempt.ErrorReason, started)
		out := inferenceruntime.InvokeResponse{Allowed: authorizationAllowed, Decision: resolved.Decision, Status: domaininference.UsageStatusDenied, UsageEventID: usageEvent.ID.String()}
		if appendErr != nil {
			return out, appendErr
		}
		if authorizationAllowed {
			return out, status.Error(codes.FailedPrecondition, attempt.ErrorReason)
		}
		return out, inferenceruntime.ErrDenied
	}
	failBeforeProvider := func(cause error, reason string) (inferenceruntime.InvokeResponse, error) {
		terminalState := domaininference.InferenceAttemptFailed
		usageStatus := domaininference.UsageStatusFailed
		if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) {
			terminalState = domaininference.InferenceAttemptCancelled
			usageStatus = domaininference.UsageStatusCanceled
		}
		completed, completionErr := m.CompleteInferenceAttempt(context.WithoutCancel(ctx), CompleteInferenceAttemptInput{AttemptID: attempt.ID, State: terminalState, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, ErrorReason: reason})
		if completed.ID != "" {
			attempt = completed
		}
		usageEvent, appendErr := m.appendUsage(context.WithoutCancel(ctx), req, resolved, domaininference.Usage{}, "", usageStatus, reason, reason, started)
		out := inferenceruntime.InvokeResponse{Allowed: true, Decision: resolved.Decision, Status: usageStatus, UsageEventID: usageEvent.ID.String()}
		return out, errors.Join(cause, completionErr, appendErr)
	}
	if req.AfterAuthorization != nil {
		if err := req.AfterAuthorization(ctx, resolved); err != nil {
			m.logManagedInferenceStageFailure("authorization_callback", err)
			return failBeforeProvider(err, "authorization_fence_failed")
		}
	}
	if err := ctx.Err(); err != nil {
		return failBeforeProvider(err, "provider_deadline_exhausted")
	}
	if req.BeforeProviderAttempt != nil {
		if err := req.BeforeProviderAttempt(ctx, resolved); err != nil {
			m.logManagedInferenceStageFailure("provider_start_callback", err)
			return failBeforeProvider(err, "provider_start_fence_failed")
		}
	}
	executed, invokeErr := m.ExecuteInferenceAttempt(ctx, ExecuteInferenceAttemptInput{ResourceScope: attempt.ResourceScope, AttemptID: attempt.ID, Input: req.Input, Prompt: req.Prompt, Messages: req.Messages, ImageInputs: req.ImageInputs, Parameters: req.Resolve.Parameters, BeforeEmbeddingCompletion: req.BeforeManagedEmbeddingCompletion, EmbeddingCompletionFailureReason: req.ManagedEmbeddingCompletionFailureReason})
	if executed.Attempt.ID != "" {
		attempt = executed.Attempt
	}
	statusValue := managedAttemptUsageStatus(attempt.State)
	allowed := attempt.State != domaininference.InferenceAttemptDenied
	if attempt.ErrorReason == "authorization_revoked" {
		allowed = false
		statusValue = domaininference.UsageStatusDenied
		invokeErr = inferenceruntime.ErrDenied
		resolved.Allowed = false
		resolved.Decision.Action = domaininference.PolicyDecisionDenied
		resolved.Decision.Reason = attempt.ErrorReason
	}
	appendCtx := ctx
	if statusValue == domaininference.UsageStatusCanceled {
		appendCtx = context.WithoutCancel(ctx)
	}
	usageEvent, appendErr := m.appendUsage(appendCtx, req, resolved, executed.Usage, executed.ProviderRequestID, statusValue, attempt.ErrorReason, attempt.ErrorReason, started)
	out := inferenceruntime.InvokeResponse{Allowed: allowed, Decision: resolved.Decision, ProviderRequestID: executed.ProviderRequestID, Text: executed.Text, JSON: executed.JSON, Embedding: executed.Embedding, Usage: executed.Usage, Status: statusValue, UsageEventID: usageEvent.ID.String()}
	if appendErr != nil {
		if invokeErr != nil {
			return out, errors.Join(invokeErr, appendErr)
		}
		return out, appendErr
	}
	return out, invokeErr
}

type managedInferenceInvocationPlan struct {
	Admission AdmitInferenceAttemptInput
}

func (m *Module) planManagedInferenceInvocation(ctx context.Context, req inferenceruntime.InvokeRequest, profileVersionID string) (managedInferenceInvocationPlan, error) {
	if err := m.ensureLinearizableControlPlaneReplicaRead(ctx); err != nil {
		return managedInferenceInvocationPlan{}, err
	}
	scope := domaininference.ResourceScope{SpaceID: strings.TrimSpace(req.Resolve.SpaceID), DomainID: strings.TrimSpace(req.Resolve.DomainID)}
	m.controlMu.RLock()
	profile, profileOK := m.controlState.ProfileVersions[profileVersionID]
	budget, budgetOK := m.controlState.BudgetPolicyVersions[profile.BudgetPolicyVersionID]
	target, targetOK := selectInferenceRouteTarget(profile, req.ManagedRoutePriority)
	endpoint := m.controlState.CatalogVersions[target.EndpointVersionID]
	model := m.controlState.CatalogVersions[target.ModelVersionID]
	capability := m.controlState.CatalogVersions[target.CapabilityVersionID]
	m.controlMu.RUnlock()
	planningBlocked := !profileOK || profile.Scope != scope || !budgetOK || !targetOK || endpoint.Endpoint == nil || model.Model == nil || capability.Capability == nil
	preflightDenial := ""
	inputTokens, outputTokens, providerMillis := int64(0), int64(0), int64(1)
	if !planningBlocked {
		resolved := managedLegacyRoute(profile, endpoint, model, capability, target)
		limits := legacyBudgetLimits(budget.Limits)
		if reserved, reservationErr := invocationInputTokenReservation(req, resolved, limits); reservationErr != nil {
			preflightDenial = budgetDenialReason(reservationErr)
		} else {
			inputTokens = reserved
		}
		if preflightDenial == "" {
			if reserved, reservationErr := invocationOutputTokenReservation(req, resolved, limits); reservationErr != nil {
				preflightDenial = budgetDenialReason(reservationErr)
			} else {
				outputTokens = reserved
			}
		}
		providerMillis = managedProviderMillisReservation(ctx, budget.Limits)
	}
	requestID := managedRequestID(req, profileVersionID)
	attemptID := managedAttemptID(req, requestID, profileVersionID)
	batchItems := req.BatchItems
	if batchItems <= 0 {
		batchItems = 1
	}
	workload := domaininference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: strings.TrimSpace(req.Resolve.ActorPrincipalID), DefinitionVersionID: strings.TrimSpace(req.Resolve.SemanticRuleID), ProcedureID: strings.TrimSpace(req.Resolve.ProcedureID), AutomationID: strings.TrimSpace(req.AutomationID), InvocationID: strings.TrimSpace(req.Resolve.InvocationID), RunID: strings.TrimSpace(req.Resolve.RunID)}
	return managedInferenceInvocationPlan{Admission: AdmitInferenceAttemptInput{AttemptID: attemptID, RequestID: requestID, ResourceScope: scope, WorkloadScope: workload, ActorPrincipalID: strings.TrimSpace(req.Resolve.ActorPrincipalID), OnBehalfOfPrincipalID: strings.TrimSpace(req.Resolve.OnBehalfOfPrincipalID), Operation: string(req.Resolve.Operation), UsageMode: managedWorkloadMode(req), ProfileVersionID: profileVersionID, RoutePriority: req.ManagedRoutePriority, BatchItems: batchItems, ReservedInputTokens: inputTokens, ReservedOutputTokens: outputTokens, ReservedProviderMillis: providerMillis, DataClasses: append([]string(nil), req.ManagedDataClasses...), PreflightDenialReason: preflightDenial}}, nil
}

func managedRequestID(req inferenceruntime.InvokeRequest, profileVersionID string) string {
	candidate := firstManagedIdentity(req.RequestID, req.Resolve.InvocationID, req.Resolve.RunID)
	if parsed, err := uuid.Parse(candidate); err == nil {
		return parsed.String()
	}
	if candidate == "" {
		return uuid.NewString()
	}
	return uuid.NewSHA1(managedInferenceRequestNamespace, []byte(profileVersionID+"\x00"+candidate)).String()
}

func managedAttemptID(req inferenceruntime.InvokeRequest, requestID, profileVersionID string) string {
	candidate := firstManagedIdentity(req.ManagedAttemptID, string(req.BudgetAttemptID))
	if parsed, err := uuid.Parse(candidate); err == nil {
		return parsed.String()
	}
	if candidate != "" {
		return uuid.NewSHA1(managedInferenceAttemptNamespace, []byte(profileVersionID+"\x00"+candidate)).String()
	}
	retryIndex := req.BudgetRetryIndex
	if req.BudgetRetry && retryIndex <= 0 {
		retryIndex = 1
	}
	material := fmt.Sprintf("%s\x00%s\x00%d\x00%d", profileVersionID, requestID, retryIndex, req.ManagedRoutePriority)
	return uuid.NewSHA1(managedInferenceAttemptNamespace, []byte(material)).String()
}

func firstManagedIdentity(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}

func managedProviderMillisReservation(ctx context.Context, limits domaininference.BudgetLimitsContract) int64 {
	value := limits.MaximumProviderMillisPerRequest
	if value <= 0 {
		value = limits.MaximumProviderMillis
	}
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline).Milliseconds()
		if remaining <= 0 {
			return 1
		}
		if value <= 0 || remaining < value {
			value = remaining
		}
	}
	if value <= 0 {
		value = int64((5 * time.Minute) / time.Millisecond)
	}
	if value > maxInferenceProviderMillis {
		value = maxInferenceProviderMillis
	}
	return value
}

func managedWorkloadMode(req inferenceruntime.InvokeRequest) domaininference.WorkloadMode {
	if req.ManagedUsageMode != "" {
		return req.ManagedUsageMode
	}
	if req.Resolve.ManagedWorkloadMode != "" {
		return req.Resolve.ManagedWorkloadMode
	}
	switch req.Resolve.UsageMode {
	case domaininference.UsageModeInteractive:
		return domaininference.WorkloadInteractive
	case domaininference.UsageModeAutomation:
		return domaininference.WorkloadAutomation
	case domaininference.UsageModeBackground:
		return domaininference.WorkloadBackground
	case domaininference.UsageModeSemantic:
		if req.ReuseUnchangedPolicyDecision {
			return domaininference.WorkloadRetrieval
		}
		return domaininference.WorkloadManagedGeneration
	default:
		return domaininference.WorkloadMode(strings.ToUpper(strings.TrimSpace(string(req.Resolve.UsageMode))))
	}
}

func legacyBudgetLimits(value domaininference.BudgetLimitsContract) domaininference.BudgetLimits {
	return domaininference.BudgetLimits{MaxRequests: value.MaximumRequests, MaxAttempts: value.MaximumAttempts, MaxRetryAttempts: value.MaximumRetryAttempts, MaxConcurrentProviderCalls: value.MaximumConcurrentProviderCalls, BatchingMode: domaininference.BatchingMode(strings.ToLower(value.BatchingMode)), MaxBatchItems: value.MaximumBatchItems, MaxInputTokensPerRequest: value.MaximumInputTokensPerRequest, MaxOutputTokensPerRequest: value.MaximumOutputTokensPerRequest, MaxInputTokens: value.MaximumInputTokens, MaxOutputTokens: value.MaximumOutputTokens, MaxProviderMillisPerRequest: value.MaximumProviderMillisPerRequest, MaxProviderMillis: value.MaximumProviderMillis, Currency: value.Currency, PriceDefinitionVersion: value.PriceDefinitionVersionID, MaxEstimatedCostMicros: value.MaximumEstimatedCostMicros}
}

func managedAdmissionBudgetDenial(reason string) bool {
	switch strings.TrimSpace(reason) {
	case "budget_policy_incompatible", "batch_limit_exceeded", "invalid_reservation", "input_tokens_per_request_exceeded", "output_tokens_per_request_exceeded", "provider_time_per_request_exceeded", "price_definition_unavailable", "request_limit_exhausted", "attempt_limit_exhausted", "retry_limit_exhausted", "concurrency_limit_exhausted", "input_token_limit_exhausted", "output_token_limit_exhausted", "provider_time_limit_exhausted", "cost_limit_exhausted", "input_token_reservation_unavailable", "output_token_reservation_unavailable", "cost_overflow":
		return true
	default:
		return false
	}
}

func managedAttemptUsageStatus(state domaininference.InferenceAttemptState) domaininference.UsageStatus {
	switch state {
	case domaininference.InferenceAttemptSucceeded:
		return domaininference.UsageStatusSucceeded
	case domaininference.InferenceAttemptDenied:
		return domaininference.UsageStatusDenied
	case domaininference.InferenceAttemptCancelled:
		return domaininference.UsageStatusCanceled
	default:
		return domaininference.UsageStatusFailed
	}
}

func (m *Module) resolveManagedInference(ctx context.Context, req inferenceruntime.ResolveRequest, profileVersionID string) (inferenceruntime.ResolveResult, error) {
	if err := m.ensureLinearizableControlPlaneReplicaRead(ctx); err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	scope := domaininference.ResourceScope{SpaceID: strings.TrimSpace(req.SpaceID), DomainID: strings.TrimSpace(req.DomainID)}
	admission := inferenceAttemptAdmission{AttemptID: uuid.NewString(), RequestID: uuid.NewString(), ResourceScope: scope, WorkloadScope: domaininference.InferenceWorkloadScope{ResourceScope: scope, PrincipalID: strings.TrimSpace(req.ActorPrincipalID), DefinitionVersionID: strings.TrimSpace(req.SemanticRuleID), ProcedureID: strings.TrimSpace(req.ProcedureID), InvocationID: strings.TrimSpace(req.InvocationID), RunID: strings.TrimSpace(req.RunID)}, ActorPrincipalID: strings.TrimSpace(req.ActorPrincipalID), OnBehalfOfPrincipalID: strings.TrimSpace(req.OnBehalfOfPrincipalID), Operation: string(req.Operation), UsageMode: managedWorkloadMode(inferenceruntime.InvokeRequest{Resolve: req}), ProfileVersionID: profileVersionID, BatchItems: 1, ReservedProviderMillis: 1}
	if err := normalizeInferenceAttemptAdmission(&admission); err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	m.controlMu.RLock()
	state := m.controlState
	profile, ok := state.ProfileVersions[profileVersionID]
	if !ok || profile.Scope != scope || profile.Lifecycle == catalogmodel.LifecycleRetired || profile.Lifecycle == catalogmodel.LifecycleDeleted || profile.Readiness != catalogmodel.ReadinessReady || profile.Operation != admission.Operation || !workloadModeContains(profile.UsageModes, admission.UsageMode) {
		m.controlMu.RUnlock()
		return m.persistManagedDecision(ctx, req, inferenceruntime.ResolveResult{}, nil, false, "profile_version_unavailable")
	}
	target, ok := managedRouteForResolve(profile, req)
	if !ok {
		m.controlMu.RUnlock()
		return m.persistManagedDecision(ctx, req, inferenceruntime.ResolveResult{}, nil, false, "route_target_unavailable")
	}
	endpoint, endpointOK := state.CatalogVersions[target.EndpointVersionID]
	model, modelOK := state.CatalogVersions[target.ModelVersionID]
	capability, capabilityOK := state.CatalogVersions[target.CapabilityVersionID]
	result := managedLegacyRoute(profile, endpoint, model, capability, target)
	attempt := domaininference.InferenceAttempt{ID: admission.AttemptID, ResourceScope: scope, WorkloadScope: admission.WorkloadScope, ActorPrincipalID: admission.ActorPrincipalID, OnBehalfOfPrincipalID: admission.OnBehalfOfPrincipalID, Operation: admission.Operation, UsageMode: admission.UsageMode, ProfileVersionID: profile.ID, EndpointVersionID: target.EndpointVersionID, ModelVersionID: target.ModelVersionID, CapabilityVersionID: target.CapabilityVersionID, CredentialID: target.CredentialID}
	reason := "allowed"
	allowed := endpointOK && modelOK && capabilityOK && endpoint.Endpoint != nil && model.Model != nil && capability.Capability != nil && endpoint.Lifecycle != catalogmodel.LifecycleRetired && endpoint.Lifecycle != catalogmodel.LifecycleDeleted && model.Lifecycle != catalogmodel.LifecycleRetired && model.Lifecycle != catalogmodel.LifecycleDeleted && capability.Lifecycle != catalogmodel.LifecycleRetired && capability.Lifecycle != catalogmodel.LifecycleDeleted && endpoint.Readiness == catalogmodel.ReadinessReady && model.Readiness == catalogmodel.ReadinessReady && capability.Readiness == catalogmodel.ReadinessReady
	if !allowed {
		reason = "route_contract_unavailable"
	} else if target.CredentialID != "" {
		credential, credentialOK := state.Credentials[target.CredentialID]
		if !credentialOK || credential.Status != domaininference.ManagedCredentialActive || !credential.DeleteTime.IsZero() {
			allowed, reason = false, "credential_unavailable"
		} else if grant, grantOK := selectInferenceCredentialGrant(state, admission, attempt, time.Now().UTC()); !grantOK {
			allowed, reason = false, "credential_grant_unavailable"
		} else {
			attempt.CredentialGrantID = grant.ID
			result.CredentialGrant.ID, _ = uuid.Parse(grant.ID)
		}
	}
	var policyIDs []string
	if allowed {
		if policies, denial := evaluateInferenceAuthorizationPolicies(state, admission, attempt, endpoint, time.Now().UTC()); denial != "" {
			allowed, reason = false, denial
		} else {
			policyIDs = policies
		}
	}
	m.controlMu.RUnlock()
	return m.persistManagedDecision(ctx, req, result, policyIDs, allowed, reason)
}

func managedRouteForResolve(profile domaininference.InferenceProfileVersion, req inferenceruntime.ResolveRequest) (domaininference.RouteTarget, bool) {
	for _, target := range profile.RoutePolicy.OrderedTargets {
		if req.EndpointID != uuid.Nil && target.EndpointVersionID != req.EndpointID.String() {
			continue
		}
		if req.ModelID != uuid.Nil && target.ModelVersionID != req.ModelID.String() {
			continue
		}
		if req.CapabilityID != uuid.Nil && target.CapabilityVersionID != req.CapabilityID.String() {
			continue
		}
		return target, true
	}
	return domaininference.RouteTarget{}, false
}

func (m *Module) managedResolveResultForAttempt(ctx context.Context, req inferenceruntime.ResolveRequest, attempt domaininference.InferenceAttempt, allowed bool) (inferenceruntime.ResolveResult, error) {
	m.controlMu.RLock()
	profile := m.controlState.ProfileVersions[attempt.ProfileVersionID]
	endpoint := m.controlState.CatalogVersions[attempt.EndpointVersionID]
	model := m.controlState.CatalogVersions[attempt.ModelVersionID]
	capability := m.controlState.CatalogVersions[attempt.CapabilityVersionID]
	target := domaininference.RouteTarget{EndpointVersionID: attempt.EndpointVersionID, ModelVersionID: attempt.ModelVersionID, CapabilityVersionID: attempt.CapabilityVersionID, CredentialID: attempt.CredentialID}
	result := managedLegacyRoute(profile, endpoint, model, capability, target)
	if grantID, err := uuid.Parse(attempt.CredentialGrantID); err == nil {
		result.CredentialGrant.ID = grantID
	}
	policyIDs := append([]string(nil), attempt.AuthorizationPolicyIDs...)
	reason := attempt.ErrorReason
	if allowed {
		reason = "allowed"
	}
	m.controlMu.RUnlock()
	return m.persistManagedDecision(ctx, req, result, policyIDs, allowed, reason)
}

func (m *Module) persistManagedDecision(ctx context.Context, req inferenceruntime.ResolveRequest, result inferenceruntime.ResolveResult, policyIDs []string, allowed bool, reason string) (inferenceruntime.ResolveResult, error) {
	action := domaininference.PolicyDecisionDenied
	if allowed {
		action = domaininference.PolicyDecisionAllowed
	}
	decision := decisionFromResolve(req, result, action, policyIDs, reason)
	spaceMgr, err := m.SpaceManager(ctx, strings.TrimSpace(req.SpaceID))
	if err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	globalRevision, spaceRevision, err := m.CurrentAuthorizationRevisions(ctx, req.SpaceID)
	if err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	decision.GlobalAuthorizationRevision = globalRevision
	decision.SpaceAuthorizationRevision = spaceRevision
	decision.AuthorizationRevision = combineAuthorizationRevisions(globalRevision, spaceRevision)
	decision.Metadata = map[string]any{"managed_inference_authority": true, "profile_version_id": strings.TrimSpace(req.ProfileRef)}
	stored, err := spaceMgr.UpsertPolicyDecision(ctx, decision)
	if err != nil {
		return inferenceruntime.ResolveResult{}, err
	}
	result.Allowed = stored.Action == domaininference.PolicyDecisionAllowed
	result.Decision = stored
	return result, nil
}

func managedLegacyRoute(profile domaininference.InferenceProfileVersion, endpointVersion, modelVersion, capabilityVersion domaininference.InferenceCatalogVersion, target domaininference.RouteTarget) inferenceruntime.ResolveResult {
	profileID, _ := uuid.Parse(profile.ProfileID)
	endpointID, _ := uuid.Parse(endpointVersion.ID)
	modelID, _ := uuid.Parse(modelVersion.ID)
	capabilityID, _ := uuid.Parse(capabilityVersion.ID)
	credentialID, _ := uuid.Parse(target.CredentialID)
	result := inferenceruntime.ResolveResult{Profile: domaininference.Profile{ID: profileID, SpaceID: profile.Scope.SpaceID, Operation: domaininference.Operation(profile.Operation), DefaultParameters: managedDefaultParameters(profile.DefaultParameters), Enabled: true}, Credential: domaininference.Credential{ID: credentialID, EndpointID: endpointID, Status: domaininference.CredentialStatusActive}}
	if endpointVersion.Endpoint != nil {
		result.Endpoint = domaininference.Endpoint{ID: endpointID, ConnectorType: domaininference.ConnectorType(endpointVersion.Endpoint.ConnectorType), BaseURL: endpointVersion.Endpoint.EndpointURL, NetworkClass: domaininference.NetworkClass(strings.ToLower(endpointVersion.Endpoint.NetworkClass)), PrivacyClass: domaininference.PrivacyClass(strings.ToLower(endpointVersion.Endpoint.PrivacyClass)), Enabled: true}
	}
	if modelVersion.Model != nil {
		result.Model = domaininference.Model{ID: modelID, Kind: domaininference.ModelKind(strings.ToLower(modelVersion.Model.Kind)), ProviderModelName: modelVersion.Model.ProviderModelName, MaxOutputTokens: int(modelVersion.Model.MaximumOutputTokens), Enabled: true}
	}
	if capabilityVersion.Capability != nil {
		result.Capability = domaininference.Capability{ID: capabilityID, EndpointID: endpointID, ModelID: modelID, Operation: domaininference.Operation(capabilityVersion.Capability.Operation), SupportsJSONMode: capabilityVersion.Capability.SupportsJSONMode, SupportsToolCalls: capabilityVersion.Capability.SupportsToolCalls, BatchingMode: domaininference.BatchingMode(strings.ToLower(capabilityVersion.Capability.BatchingMode)), MaxBatchItems: int(capabilityVersion.Capability.MaximumBatchItems), MaxInputTokens: int(capabilityVersion.Capability.MaximumInputTokens), MaxOutputTokens: int(capabilityVersion.Capability.MaximumOutputTokens), Enabled: true}
	}
	return result
}

func managedDefaultParameters(values map[string]catalogmodel.ParameterValue) domaininference.Parameters {
	var out domaininference.Parameters
	if value, ok := values["temperature"]; ok && value.Kind == catalogmodel.ParameterNumber {
		value := value.Number
		out.Temperature = &value
	}
	if value, ok := values["max_input_tokens"]; ok && value.Kind == catalogmodel.ParameterInteger {
		out.MaxInputTokens = int(value.Integer)
	}
	if value, ok := values["max_output_tokens"]; ok && value.Kind == catalogmodel.ParameterInteger {
		out.MaxOutputTokens = int(value.Integer)
	}
	if value, ok := values["response_format"]; ok && value.Kind == catalogmodel.ParameterString {
		out.ResponseFormat = value.String
	}
	return out
}
