package service

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	catalogmodel "github.com/myceldb/mycel/internal/catalog/model"
	inference "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/runtime/faultinject"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	maxAuthoritativeInferenceAttempts      = 10_000
	maxAuthoritativeInferenceAttemptEvents = 100_000
	maxInferenceProviderMillis             = int64((24 * time.Hour) / time.Millisecond)
	inferenceAttemptCursorLease            = 15 * time.Minute
)

var ErrInferenceAttemptDenied = errors.New("inference attempt admission denied")
var ErrInferenceAttemptAlreadyStarted = errors.New("inference attempt provider start is already fenced")

type InferenceAttemptAdmissionError struct{ Reason string }

func (e InferenceAttemptAdmissionError) Error() string {
	if e.Reason == "" {
		return ErrInferenceAttemptDenied.Error()
	}
	return ErrInferenceAttemptDenied.Error() + ": " + e.Reason
}
func (e InferenceAttemptAdmissionError) Is(target error) bool {
	return target == ErrInferenceAttemptDenied
}

type AdmitInferenceAttemptInput struct {
	AttemptID              string
	RequestID              string
	ResourceScope          inference.ResourceScope
	WorkloadScope          inference.InferenceWorkloadScope
	ActorPrincipalID       string
	OnBehalfOfPrincipalID  string
	Operation              string
	UsageMode              inference.WorkloadMode
	ProfileVersionID       string
	RoutePriority          uint32
	BatchItems             int64
	ReservedInputTokens    int64
	ReservedOutputTokens   int64
	ReservedProviderMillis int64
	ReservedCostMicros     int64
	DataClasses            []string
	PreflightDenialReason  string
}

type inferenceAttemptAdmission struct {
	AttemptID              string                           `json:"attempt_id"`
	RequestID              string                           `json:"request_id"`
	ResourceScope          inference.ResourceScope          `json:"resource_scope"`
	WorkloadScope          inference.InferenceWorkloadScope `json:"workload_scope"`
	ActorPrincipalID       string                           `json:"actor_principal_id"`
	OnBehalfOfPrincipalID  string                           `json:"on_behalf_of_principal_id,omitempty"`
	Operation              string                           `json:"operation"`
	UsageMode              inference.WorkloadMode           `json:"usage_mode"`
	ProfileVersionID       string                           `json:"profile_version_id"`
	RoutePriority          uint32                           `json:"route_priority,omitempty"`
	BatchItems             int64                            `json:"batch_items"`
	ReservedInputTokens    int64                            `json:"reserved_input_tokens,omitempty"`
	ReservedOutputTokens   int64                            `json:"reserved_output_tokens,omitempty"`
	ReservedProviderMillis int64                            `json:"reserved_provider_millis"`
	ReservedCostMicros     int64                            `json:"reserved_cost_micros,omitempty"`
	DataClasses            []string                         `json:"data_classes,omitempty"`
	PreflightDenialReason  string                           `json:"preflight_denial_reason,omitempty"`
}

type CompleteInferenceAttemptInput struct {
	AttemptID             string
	State                 inference.InferenceAttemptState
	UsageKnown            bool
	OutcomeKnown          bool
	ProviderDurationKnown bool
	InputTokens           int64
	OutputTokens          int64
	ProviderMillis        int64
	ChargedCostMicros     int64
	ProviderRequestID     string
	ErrorReason           string
	TokenCountSource      string
}

type inferenceAttemptCompletion struct {
	State                 inference.InferenceAttemptState `json:"state"`
	UsageKnown            bool                            `json:"usage_known,omitempty"`
	OutcomeKnown          bool                            `json:"outcome_known,omitempty"`
	ProviderDurationKnown bool                            `json:"provider_duration_known,omitempty"`
	InputTokens           int64                           `json:"input_tokens,omitempty"`
	OutputTokens          int64                           `json:"output_tokens,omitempty"`
	ProviderMillis        int64                           `json:"provider_millis,omitempty"`
	ChargedCostMicros     int64                           `json:"charged_cost_micros,omitempty"`
	ProviderRequestID     string                          `json:"provider_request_id,omitempty"`
	ErrorReason           string                          `json:"error_reason,omitempty"`
	TokenCountSource      string                          `json:"token_count_source,omitempty"`
}

type ProviderStartResult struct {
	Attempt inference.InferenceAttempt
	Secret  []byte
}

type InferenceAttemptWatchCursor struct {
	Sequence   uint64
	Token      string
	ExpireTime time.Time
}

func (m *Module) AdmitInferenceAttempt(ctx context.Context, input AdmitInferenceAttemptInput) (inference.InferenceAttempt, bool, error) {
	admission := inferenceAttemptAdmission{AttemptID: input.AttemptID, RequestID: input.RequestID, ResourceScope: input.ResourceScope, WorkloadScope: input.WorkloadScope, ActorPrincipalID: input.ActorPrincipalID, OnBehalfOfPrincipalID: input.OnBehalfOfPrincipalID, Operation: input.Operation, UsageMode: input.UsageMode, ProfileVersionID: input.ProfileVersionID, RoutePriority: input.RoutePriority, BatchItems: input.BatchItems, ReservedInputTokens: input.ReservedInputTokens, ReservedOutputTokens: input.ReservedOutputTokens, ReservedProviderMillis: input.ReservedProviderMillis, ReservedCostMicros: input.ReservedCostMicros, DataClasses: append([]string(nil), input.DataClasses...), PreflightDenialReason: input.PreflightDenialReason}
	if err := normalizeInferenceAttemptAdmission(&admission); err != nil {
		return inference.InferenceAttempt{}, false, err
	}
	commandID := "admit-inference-attempt:" + admission.AttemptID
	mutation := inferenceControlMutation{Version: 1, Kind: controlAdmitInferenceAttempt, CommandID: commandID, At: time.Now().UTC(), AttemptID: admission.AttemptID, AttemptAdmission: &admission}
	m.controlMu.RLock()
	_, duplicate := m.controlState.AppliedCommands[commandID]
	m.controlMu.RUnlock()
	if !duplicate {
		if faultErr := m.hitFault(faultinject.ProviderAttemptReserve); faultErr != nil {
			return inference.InferenceAttempt{}, false, faultErr
		}
	}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceAttempt{}, duplicate, err
	}
	attempt, err := m.GetInferenceAttempt(ctx, admission.ResourceScope, admission.AttemptID)
	if err != nil {
		return inference.InferenceAttempt{}, duplicate, err
	}
	m.observeInferenceAttemptTerminal(attempt)
	if attempt.State == inference.InferenceAttemptDenied {
		return attempt, duplicate, InferenceAttemptAdmissionError{Reason: attempt.ErrorReason}
	}
	return attempt, duplicate, nil
}

func (m *Module) GetInferenceAttempt(ctx context.Context, scope inference.ResourceScope, id string) (inference.InferenceAttempt, error) {
	var forwarded inference.InferenceAttempt
	if ok, err := m.forwardControlPlaneRead(ctx, "get_attempt", struct {
		Scope inference.ResourceScope `json:"scope"`
		ID    string                  `json:"id"`
	}{scope, id}, &forwarded); err != nil {
		return inference.InferenceAttempt{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.ensureLinearizableControlPlaneReplicaRead(ctx); err != nil {
		if forwarder := m.managedQueryForwarderFor(ctx); forwarder != nil {
			return forwarder.ForwardManagedQueryAttempt(ctx, scope, id)
		}
		return inference.InferenceAttempt{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	item, ok := m.controlState.InferenceAttempts[strings.TrimSpace(id)]
	if !ok || item.ResourceScope != scope {
		return inference.InferenceAttempt{}, status.Error(codes.NotFound, "inference attempt not found")
	}
	return cloneInferenceAttempt(item), nil
}

func (m *Module) ListInferenceAttempts(ctx context.Context, scope inference.ResourceScope) ([]inference.InferenceAttempt, error) {
	var forwarded []inference.InferenceAttempt
	if ok, err := m.forwardControlPlaneRead(ctx, "list_attempts", struct {
		Scope inference.ResourceScope `json:"scope"`
	}{scope}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceAttempt, 0)
	for _, item := range m.controlState.InferenceAttempts {
		if item.ResourceScope == scope {
			items = append(items, cloneInferenceAttempt(item))
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Sequence < items[j].Sequence })
	return items, nil
}

func (m *Module) ListInferenceAttemptEvents(ctx context.Context, scope inference.ResourceScope, after uint64) ([]inference.InferenceAttemptEvent, error) {
	var forwarded []inference.InferenceAttemptEvent
	if ok, err := m.forwardControlPlaneRead(ctx, "list_attempt_events", struct {
		Scope inference.ResourceScope `json:"scope"`
		After uint64                  `json:"after"`
	}{scope, after}, &forwarded); err != nil {
		return nil, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return nil, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	items := make([]inference.InferenceAttemptEvent, 0)
	for _, event := range m.controlState.InferenceAttemptEvents {
		if event.Sequence > after && event.Attempt.ResourceScope == scope {
			items = append(items, cloneInferenceAttemptEvent(event))
		}
	}
	return items, nil
}

func (m *Module) StartInferenceProviderAttempt(ctx context.Context, scope inference.ResourceScope, attemptID string) (ProviderStartResult, error) {
	attemptID = strings.TrimSpace(attemptID)
	if _, err := uuid.Parse(attemptID); err != nil {
		return ProviderStartResult{}, status.Error(codes.InvalidArgument, "inference attempt id must be a UUID")
	}
	if err := m.ensureLinearizableControlPlaneReplicaRead(ctx); err != nil {
		return ProviderStartResult{}, err
	}
	commandID := "start-inference-attempt:" + attemptID
	m.controlMu.RLock()
	item, ok := m.controlState.InferenceAttempts[attemptID]
	_, alreadySubmitted := m.controlState.AppliedCommands[commandID]
	m.controlMu.RUnlock()
	if !ok || item.ResourceScope != scope {
		return ProviderStartResult{}, status.Error(codes.NotFound, "inference attempt not found")
	}
	if alreadySubmitted || item.ProviderStartFenced || item.State != inference.InferenceAttemptBudgetReserved {
		return ProviderStartResult{Attempt: cloneInferenceAttempt(item)}, ErrInferenceAttemptAlreadyStarted
	}
	if faultErr := m.hitFault(faultinject.ProviderStartFence); faultErr != nil {
		return ProviderStartResult{Attempt: cloneInferenceAttempt(item)}, faultErr
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlStartInferenceAttempt, CommandID: commandID, At: time.Now().UTC(), AttemptID: attemptID, Scope: scope, StartAuthorizationID: uuid.NewString()}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		if current, readErr := m.GetInferenceAttempt(context.WithoutCancel(ctx), scope, attemptID); readErr == nil {
			return ProviderStartResult{Attempt: current}, err
		}
		return ProviderStartResult{Attempt: cloneInferenceAttempt(item)}, err
	}
	attempt, err := m.GetInferenceAttempt(ctx, scope, attemptID)
	if err != nil {
		return ProviderStartResult{}, err
	}
	secret, err := m.decryptInferenceAttemptSecret(ctx, attempt)
	if err != nil {
		return ProviderStartResult{Attempt: attempt}, err
	}
	return ProviderStartResult{Attempt: attempt, Secret: secret}, nil
}

func (m *Module) CompleteInferenceAttempt(ctx context.Context, input CompleteInferenceAttemptInput) (inference.InferenceAttempt, error) {
	completion := inferenceAttemptCompletion{State: input.State, UsageKnown: input.UsageKnown, OutcomeKnown: input.OutcomeKnown, ProviderDurationKnown: input.ProviderDurationKnown, InputTokens: input.InputTokens, OutputTokens: input.OutputTokens, ProviderMillis: input.ProviderMillis, ChargedCostMicros: input.ChargedCostMicros, ProviderRequestID: input.ProviderRequestID, ErrorReason: input.ErrorReason, TokenCountSource: input.TokenCountSource}
	if err := normalizeInferenceAttemptCompletion(&completion); err != nil {
		return inference.InferenceAttempt{}, err
	}
	attemptID := strings.TrimSpace(input.AttemptID)
	if _, err := uuid.Parse(attemptID); err != nil {
		return inference.InferenceAttempt{}, status.Error(codes.InvalidArgument, "inference attempt id must be a UUID")
	}
	commandID := "complete-inference-attempt:" + attemptID
	m.controlMu.RLock()
	_, duplicate := m.controlState.AppliedCommands[commandID]
	m.controlMu.RUnlock()
	if !duplicate {
		if faultErr := m.hitFault(faultinject.ProviderTerminalPublication); faultErr != nil {
			return inference.InferenceAttempt{}, faultErr
		}
	}
	mutation := inferenceControlMutation{Version: 1, Kind: controlCompleteInferenceAttempt, CommandID: commandID, At: time.Now().UTC(), AttemptID: attemptID, AttemptCompletion: &completion}
	if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
		return inference.InferenceAttempt{}, err
	}
	m.controlMu.RLock()
	item, ok := m.controlState.InferenceAttempts[attemptID]
	m.controlMu.RUnlock()
	if !ok {
		return inference.InferenceAttempt{}, status.Error(codes.Internal, "completed inference attempt is unavailable")
	}
	item = cloneInferenceAttempt(item)
	m.observeInferenceAttemptTerminal(item)
	if item.ErrorReason == "reservation_exceeded" {
		return item, ErrBudgetAccounting
	}
	return item, nil
}

func (m *Module) ReconcileInferenceAttempts(ctx context.Context, now time.Time, limit int) (int, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if limit <= 0 || limit > 1000 {
		return 0, status.Error(codes.InvalidArgument, "inference attempt reconciliation limit must be between 1 and 1000")
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return 0, err
	}
	m.controlMu.RLock()
	ids := make([]string, 0)
	for id, item := range m.controlState.InferenceAttempts {
		if len(ids) >= limit {
			break
		}
		if (item.State == inference.InferenceAttemptBudgetReserved || item.State == inference.InferenceAttemptProviderStarted) && !item.ReservedUntil.IsZero() && !now.Before(item.ReservedUntil) {
			ids = append(ids, id)
		}
	}
	m.controlMu.RUnlock()
	sort.Strings(ids)
	count := 0
	for _, id := range ids {
		mutation := inferenceControlMutation{Version: 1, Kind: controlReconcileInferenceAttempt, CommandID: "reconcile-inference-attempt:" + id, At: now, AttemptID: id}
		if err := m.submitInferenceControlMutation(ctx, mutation); err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				continue
			}
			return count, err
		}
		m.controlMu.RLock()
		item, ok := m.controlState.InferenceAttempts[id]
		m.controlMu.RUnlock()
		if ok {
			m.observeInferenceAttemptTerminal(cloneInferenceAttempt(item))
		}
		count++
	}
	return count, nil
}

func (m *Module) GetInferenceBudgetUsage(ctx context.Context, scope inference.ResourceScope, budgetVersionID string, workload inference.InferenceWorkloadScope) (inference.InferenceBudgetUsageStatus, error) {
	var forwarded inference.InferenceBudgetUsageStatus
	if ok, err := m.forwardControlPlaneRead(ctx, "get_budget_usage", struct {
		Scope           inference.ResourceScope          `json:"scope"`
		BudgetVersionID string                           `json:"budget_version_id"`
		Workload        inference.InferenceWorkloadScope `json:"workload"`
	}{scope, budgetVersionID, workload}, &forwarded); err != nil {
		return inference.InferenceBudgetUsageStatus{}, err
	} else if ok {
		return forwarded, nil
	}
	if err := m.EnsureLinearizableControlPlaneRead(ctx); err != nil {
		return inference.InferenceBudgetUsageStatus{}, err
	}
	if err := normalizeInferenceWorkloadScope(scope, &workload); err != nil {
		return inference.InferenceBudgetUsageStatus{}, err
	}
	m.controlMu.RLock()
	defer m.controlMu.RUnlock()
	budget, ok := m.controlState.BudgetPolicyVersions[strings.TrimSpace(budgetVersionID)]
	if !ok || budget.Scope != scope {
		return inference.InferenceBudgetUsageStatus{}, status.Error(codes.NotFound, "inference budget policy version not found")
	}
	usage, start, end := inferenceAttemptBudgetUsage(m.controlState, budget.ID, workload)
	return inference.InferenceBudgetUsageStatus{BudgetPolicyVersionID: budget.ID, WorkloadScope: workload, EffectiveLimits: budget.Limits, Usage: usage, WindowStartTime: start, WindowEndTime: end, ObservedRevision: m.controlState.Revision}, nil
}

func (m *Module) NewInferenceAttemptWatchCursor(scope inference.ResourceScope, sequence uint64, at time.Time) (InferenceAttemptWatchCursor, error) {
	if at.IsZero() {
		at = time.Now().UTC()
	}
	expires := at.Add(inferenceAttemptCursorLease)
	m.controlMu.RLock()
	tokenMaterial, err := inferenceAttemptCursorMaterial(m.controlState, scope, sequence)
	m.controlMu.RUnlock()
	if err != nil {
		return InferenceAttemptWatchCursor{}, err
	}
	return InferenceAttemptWatchCursor{Sequence: sequence, Token: inferenceAttemptCursorToken(scope, sequence, expires, tokenMaterial), ExpireTime: expires}, nil
}

func (m *Module) ValidateInferenceAttemptWatchCursor(scope inference.ResourceScope, cursor InferenceAttemptWatchCursor, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if cursor.ExpireTime.IsZero() || !now.Before(cursor.ExpireTime) {
		return status.Error(codes.FailedPrecondition, "inference attempt watch cursor is expired")
	}
	m.controlMu.RLock()
	material, err := inferenceAttemptCursorMaterial(m.controlState, scope, cursor.Sequence)
	m.controlMu.RUnlock()
	if err != nil {
		return err
	}
	expected := inferenceAttemptCursorToken(scope, cursor.Sequence, cursor.ExpireTime, material)
	provided, err := hex.DecodeString(cursor.Token)
	if err != nil {
		return status.Error(codes.InvalidArgument, "inference attempt watch cursor token is invalid")
	}
	expectedBytes, _ := hex.DecodeString(expected)
	if len(provided) != len(expectedBytes) || subtle.ConstantTimeCompare(provided, expectedBytes) != 1 {
		return status.Error(codes.InvalidArgument, "inference attempt watch cursor token is invalid")
	}
	return nil
}

func applyInferenceAttemptMutation(state *inferenceControlState, mutation inferenceControlMutation, nextRevision uint64) (bool, error) {
	switch mutation.Kind {
	case controlAdmitInferenceAttempt:
		if mutation.AttemptAdmission == nil {
			return true, status.Error(codes.InvalidArgument, "inference attempt admission is required")
		}
		admission := *mutation.AttemptAdmission
		if err := normalizeInferenceAttemptAdmission(&admission); err != nil {
			return true, err
		}
		if _, ok := state.InferenceAttempts[admission.AttemptID]; ok {
			return true, status.Error(codes.AlreadyExists, "inference attempt already exists")
		}
		if len(state.InferenceAttempts) >= maxAuthoritativeInferenceAttempts || len(state.InferenceAttemptEvents) >= maxAuthoritativeInferenceAttemptEvents {
			return true, status.Error(codes.ResourceExhausted, "inference attempt retention capacity is exhausted")
		}
		attempt, denial := decideInferenceAttemptAdmission(*state, admission, mutation.At)
		attempt.CreateRevision, attempt.UpdateRevision = nextRevision, nextRevision
		attempt.AdmittedTime, attempt.UpdateTime = mutation.At, mutation.At
		if denial != "" {
			attempt.State = inference.InferenceAttemptDenied
			attempt.ErrorReason = denial
			attempt.OutcomeKnown = true
			attempt.CompletedTime = mutation.At
			attempt.SanitizedEvidence = map[string]string{"denial_reason": denial}
		}
		appendInferenceAttemptEvent(state, &attempt, mutation.At)
		state.InferenceAttempts[attempt.ID] = attempt
		return true, nil
	case controlStartInferenceAttempt:
		item, ok := state.InferenceAttempts[mutation.AttemptID]
		if !ok || item.ResourceScope != mutation.Scope {
			return true, status.Error(codes.NotFound, "inference attempt not found")
		}
		if item.State != inference.InferenceAttemptBudgetReserved || item.ProviderStartFenced {
			return true, status.Error(codes.FailedPrecondition, "inference attempt is not eligible for provider start")
		}
		if !mutation.At.Before(item.ReservedUntil) {
			return true, status.Error(codes.FailedPrecondition, "inference attempt provider-start reservation expired")
		}
		if strings.TrimSpace(mutation.StartAuthorizationID) == "" {
			return true, status.Error(codes.InvalidArgument, "provider-start authorization identity is required")
		}
		if denial := recheckInferenceAttemptAuthorization(*state, item, mutation.At); denial != "" {
			return true, status.Error(codes.FailedPrecondition, denial)
		}
		if item.CredentialID != "" {
			credential := state.Credentials[item.CredentialID]
			item.CredentialSecretVersion = credential.CurrentSecretVersion
		}
		item.State = inference.InferenceAttemptProviderStarted
		item.ProviderStartFenced = true
		item.AuthorizationRevisionToken = inferenceAttemptAuthorizationEvidence(*state, item)
		item.ProviderStartTime = mutation.At
		item.UpdateRevision, item.UpdateTime = nextRevision, mutation.At
		if item.SanitizedEvidence == nil {
			item.SanitizedEvidence = map[string]string{}
		}
		if item.CredentialSecretVersion > 0 {
			item.SanitizedEvidence["credential_secret_version"] = strconv.FormatUint(item.CredentialSecretVersion, 10)
		}
		appendInferenceAttemptEvent(state, &item, mutation.At)
		state.InferenceAttempts[item.ID] = item
		return true, nil
	case controlCompleteInferenceAttempt:
		item, ok := state.InferenceAttempts[mutation.AttemptID]
		if !ok {
			return true, status.Error(codes.NotFound, "inference attempt not found")
		}
		if mutation.AttemptCompletion == nil {
			return true, status.Error(codes.InvalidArgument, "inference attempt completion is required")
		}
		completion := *mutation.AttemptCompletion
		if err := normalizeInferenceAttemptCompletion(&completion); err != nil {
			return true, err
		}
		if isTerminalInferenceAttemptState(item.State) {
			return true, status.Error(codes.FailedPrecondition, "inference attempt is already terminal")
		}
		if item.State != inference.InferenceAttemptBudgetReserved && item.State != inference.InferenceAttemptProviderStarted {
			return true, status.Error(codes.FailedPrecondition, "inference attempt cannot be completed from its current state")
		}
		if item.State == inference.InferenceAttemptBudgetReserved && (completion.State == inference.InferenceAttemptAmbiguous || completion.State == inference.InferenceAttemptSucceeded || completion.ProviderRequestID != "") {
			return true, status.Error(codes.InvalidArgument, "an attempt without a provider-start fence cannot succeed, be ambiguous or record a provider request")
		}
		if item.PriceDefinitionVersionID != "" && item.ProviderStartFenced && completion.UsageKnown && completion.OutcomeKnown {
			price, ok := state.CatalogVersions[item.PriceDefinitionVersionID]
			if !ok || price.PriceDefinition == nil || !stringListContainsExact(price.PriceDefinition.CapabilityVersionIDs, item.CapabilityVersionID) {
				return true, status.Error(codes.FailedPrecondition, "inference attempt price definition is unavailable")
			}
			charged, overflow := calculateInferencePrice(*price.PriceDefinition, item.BatchItems, completion.InputTokens, completion.OutputTokens)
			if overflow {
				charged = int64(^uint64(0) >> 1)
			}
			if completion.ChargedCostMicros != 0 && completion.ChargedCostMicros != charged {
				return true, status.Error(codes.InvalidArgument, "inference attempt charged cost does not match authoritative pricing")
			}
			completion.ChargedCostMicros = charged
		}
		applyInferenceAttemptCompletion(&item, completion, mutation.At)
		item.UpdateRevision, item.UpdateTime = nextRevision, mutation.At
		appendInferenceAttemptEvent(state, &item, mutation.At)
		state.InferenceAttempts[item.ID] = item
		return true, nil
	case controlReconcileInferenceAttempt:
		item, ok := state.InferenceAttempts[mutation.AttemptID]
		if !ok {
			return true, status.Error(codes.NotFound, "inference attempt not found")
		}
		if item.ReservedUntil.IsZero() || mutation.At.Before(item.ReservedUntil) {
			return true, status.Error(codes.FailedPrecondition, "inference attempt reservation has not expired")
		}
		switch item.State {
		case inference.InferenceAttemptBudgetReserved:
			applyInferenceAttemptCompletion(&item, inferenceAttemptCompletion{State: inference.InferenceAttemptFailed, UsageKnown: true, OutcomeKnown: true, ProviderDurationKnown: true, ErrorReason: "provider_not_started"}, mutation.At)
		case inference.InferenceAttemptProviderStarted:
			applyInferenceAttemptCompletion(&item, inferenceAttemptCompletion{State: inference.InferenceAttemptAmbiguous, ErrorReason: "provider_outcome_ambiguous"}, mutation.At)
		default:
			return true, status.Error(codes.FailedPrecondition, "inference attempt does not require reconciliation")
		}
		item.UpdateRevision, item.UpdateTime = nextRevision, mutation.At
		appendInferenceAttemptEvent(state, &item, mutation.At)
		state.InferenceAttempts[item.ID] = item
		return true, nil
	default:
		return false, nil
	}
}

func decideInferenceAttemptAdmission(state inferenceControlState, admission inferenceAttemptAdmission, at time.Time) (inference.InferenceAttempt, string) {
	attempt := inference.InferenceAttempt{ID: admission.AttemptID, RequestID: admission.RequestID, ResourceScope: admission.ResourceScope, WorkloadScope: admission.WorkloadScope, ActorPrincipalID: admission.ActorPrincipalID, OnBehalfOfPrincipalID: admission.OnBehalfOfPrincipalID, Operation: admission.Operation, UsageMode: admission.UsageMode, ProfileVersionID: admission.ProfileVersionID, State: inference.InferenceAttemptAdmitted, BatchItems: admission.BatchItems, DataClasses: append([]string(nil), admission.DataClasses...), ReservedInputTokens: admission.ReservedInputTokens, ReservedOutputTokens: admission.ReservedOutputTokens, ReservedProviderMillis: admission.ReservedProviderMillis, ReservedCostMicros: admission.ReservedCostMicros, InputTokens: admission.ReservedInputTokens, OutputTokens: admission.ReservedOutputTokens, ProviderMillis: admission.ReservedProviderMillis, ChargedCostMicros: admission.ReservedCostMicros}
	attempt.AuthorizationRevisionToken = inferenceControlHash(struct {
		GlobalToken string
		SpaceToken  string
	}{state.AuthorizationRevisionToken, state.SpaceAuthorizationTokens[admission.WorkloadScope.ResourceScope.SpaceID]})
	profile, ok := state.ProfileVersions[admission.ProfileVersionID]
	if !ok || profile.Scope != admission.ResourceScope || profile.Lifecycle == catalogmodel.LifecycleRetired || profile.Lifecycle == catalogmodel.LifecycleDeleted || profile.Readiness != catalogmodel.ReadinessReady {
		return attempt, "profile_version_unavailable"
	}
	if profile.Operation != admission.Operation || !workloadModeContains(profile.UsageModes, admission.UsageMode) {
		return attempt, "profile_operation_or_usage_mode_mismatch"
	}
	if profile.BudgetPolicyVersionID == "" {
		return attempt, "budget_policy_required"
	}
	budget, ok := state.BudgetPolicyVersions[profile.BudgetPolicyVersionID]
	if !ok || budget.Scope != admission.ResourceScope || budget.Lifecycle == catalogmodel.LifecycleRetired || budget.Lifecycle == catalogmodel.LifecycleDeleted || budget.Readiness != catalogmodel.ReadinessReady {
		return attempt, "budget_policy_unavailable"
	}
	attempt.BudgetPolicyVersionID = budget.ID
	attempt.BudgetReservationID = uuid.NewSHA1(uuid.MustParse("e2be2a19-56b6-5b4a-ad42-17d1e58f62b8"), []byte(attempt.ID)).String()
	previous := attemptsForLogicalRequest(state, admission)
	attempt.Retry = len(previous) > 0
	attempt.RetryIndex = int64(len(previous))
	if uint32(len(previous)+1) > profile.RoutePolicy.MaximumAttempts {
		return attempt, "profile_attempt_limit_exhausted"
	}
	if len(previous) > 0 && previous[len(previous)-1].State == inference.InferenceAttemptAmbiguous && !profile.RoutePolicy.RetryAmbiguousOutcomes {
		return attempt, "ambiguous_retry_not_allowed"
	}
	target, ok := selectInferenceRouteTarget(profile, admission.RoutePriority)
	if !ok {
		return attempt, "route_target_unavailable"
	}
	if !attempt.Retry && len(profile.RoutePolicy.OrderedTargets) > 0 && target.Priority != profile.RoutePolicy.OrderedTargets[0].Priority {
		return attempt, "route_priority_invalid"
	}
	if attempt.Retry && !target.FailoverEligible {
		return attempt, "route_target_not_failover_eligible"
	}
	attempt.EndpointVersionID, attempt.ModelVersionID, attempt.CapabilityVersionID, attempt.CredentialID = target.EndpointVersionID, target.ModelVersionID, target.CapabilityVersionID, target.CredentialID
	endpoint, endpointOK := state.CatalogVersions[target.EndpointVersionID]
	model, modelOK := state.CatalogVersions[target.ModelVersionID]
	capability, capabilityOK := state.CatalogVersions[target.CapabilityVersionID]
	if !endpointOK || !modelOK || !capabilityOK || endpoint.Endpoint == nil || model.Model == nil || capability.Capability == nil || endpoint.Lifecycle == catalogmodel.LifecycleRetired || endpoint.Lifecycle == catalogmodel.LifecycleDeleted || model.Lifecycle == catalogmodel.LifecycleRetired || model.Lifecycle == catalogmodel.LifecycleDeleted || capability.Lifecycle == catalogmodel.LifecycleRetired || capability.Lifecycle == catalogmodel.LifecycleDeleted || endpoint.Readiness != catalogmodel.ReadinessReady || model.Readiness != catalogmodel.ReadinessReady || capability.Readiness != catalogmodel.ReadinessReady {
		return attempt, "route_contract_unavailable"
	}
	if capability.Capability.Operation != admission.Operation || capability.Capability.BatchingMode != budget.Limits.BatchingMode || (capability.Capability.BatchingMode == "SINGLE" && admission.BatchItems != 1) || (capability.Capability.MaximumBatchItems > 0 && admission.BatchItems > int64(capability.Capability.MaximumBatchItems)) || (capability.Capability.MaximumInputTokens > 0 && admission.ReservedInputTokens > int64(capability.Capability.MaximumInputTokens)) || (capability.Capability.MaximumOutputTokens > 0 && admission.ReservedOutputTokens > int64(capability.Capability.MaximumOutputTokens)) {
		return attempt, "route_capability_limit_exceeded"
	}
	if target.CredentialID != "" {
		credential, ok := state.Credentials[target.CredentialID]
		if !ok || !credential.DeleteTime.IsZero() || credential.Status != inference.ManagedCredentialActive || credential.EndpointID != endpoint.ResourceID {
			return attempt, "credential_unavailable"
		}
		grant, ok := selectInferenceCredentialGrant(state, admission, attempt, at)
		if !ok {
			return attempt, "credential_grant_unavailable"
		}
		attempt.CredentialGrantID = grant.ID
	}
	policies, denial := evaluateInferenceAuthorizationPolicies(state, admission, attempt, endpoint, at)
	if denial != "" {
		return attempt, denial
	}
	attempt.AuthorizationPolicyIDs = policies
	if len(policies) > 0 {
		attempt.AuthorizationPolicyID = policies[0]
	}
	if admission.PreflightDenialReason != "" {
		return attempt, admission.PreflightDenialReason
	}
	if denial := priceInferenceAttemptReservation(state, budget, admission, &attempt); denial != "" {
		return attempt, denial
	}
	if denial := reserveInferenceAttemptBudget(state, budget, admission, &attempt, at); denial != "" {
		return attempt, denial
	}
	attempt.State = inference.InferenceAttemptBudgetReserved
	attempt.ReservedUntil = at.Add(time.Duration(admission.ReservedProviderMillis) * time.Millisecond)
	attempt.AuthorizationRevisionToken = inferenceAttemptAuthorizationEvidence(state, attempt)
	attempt.SanitizedEvidence = map[string]string{"route_priority": strconv.FormatUint(uint64(target.Priority), 10), "retry_index": strconv.FormatInt(attempt.RetryIndex, 10), "batch_items": strconv.FormatInt(attempt.BatchItems, 10)}
	return attempt, ""
}

func recheckInferenceAttemptAuthorization(state inferenceControlState, attempt inference.InferenceAttempt, at time.Time) string {
	admission := inferenceAttemptAdmission{AttemptID: attempt.ID, RequestID: attempt.RequestID, ResourceScope: attempt.ResourceScope, WorkloadScope: attempt.WorkloadScope, ActorPrincipalID: attempt.ActorPrincipalID, OnBehalfOfPrincipalID: attempt.OnBehalfOfPrincipalID, Operation: attempt.Operation, UsageMode: attempt.UsageMode, ProfileVersionID: attempt.ProfileVersionID, BatchItems: attempt.BatchItems, ReservedInputTokens: attempt.ReservedInputTokens, ReservedOutputTokens: attempt.ReservedOutputTokens, ReservedProviderMillis: attempt.ReservedProviderMillis, ReservedCostMicros: attempt.ReservedCostMicros, DataClasses: append([]string(nil), attempt.DataClasses...)}
	profile, ok := state.ProfileVersions[attempt.ProfileVersionID]
	if !ok || profile.Lifecycle == catalogmodel.LifecycleRetired || profile.Lifecycle == catalogmodel.LifecycleDeleted {
		return "profile_version_unavailable"
	}
	endpoint, ok := state.CatalogVersions[attempt.EndpointVersionID]
	if !ok || endpoint.Endpoint == nil || endpoint.Lifecycle == catalogmodel.LifecycleRetired || endpoint.Lifecycle == catalogmodel.LifecycleDeleted || endpoint.Readiness != catalogmodel.ReadinessReady {
		return "endpoint_version_unavailable"
	}
	if attempt.CredentialID != "" {
		credential, ok := state.Credentials[attempt.CredentialID]
		if !ok || !credential.DeleteTime.IsZero() || credential.Status != inference.ManagedCredentialActive {
			return "credential_revoked"
		}
		grant, ok := state.CredentialGrants[attempt.CredentialGrantID]
		if !ok || !inferenceCredentialGrantMatches(grant, admission, attempt, at) {
			return "credential_grant_revoked"
		}
	}
	policies, denial := evaluateInferenceAuthorizationPolicies(state, admission, attempt, endpoint, at)
	if denial != "" {
		return denial
	}
	if !sameStringSet(policies, attempt.AuthorizationPolicyIDs) {
		return "authorization_policy_changed"
	}
	return ""
}

func priceInferenceAttemptReservation(state inferenceControlState, budget inference.InferenceBudgetPolicyVersion, admission inferenceAttemptAdmission, attempt *inference.InferenceAttempt) string {
	priceID := strings.TrimSpace(budget.Limits.PriceDefinitionVersionID)
	if priceID == "" {
		if budget.Limits.MaximumEstimatedCostMicros > 0 {
			return "price_definition_unavailable"
		}
		return ""
	}
	price, ok := state.CatalogVersions[priceID]
	if !ok || price.Kind != inference.CatalogResourcePriceDefinition || price.Scope != budget.Scope || price.PriceDefinition == nil || price.Lifecycle != catalogmodel.LifecycleActive || price.Readiness != catalogmodel.ReadinessReady || price.PriceDefinition.Currency != budget.Limits.Currency || !stringListContainsExact(price.PriceDefinition.CapabilityVersionIDs, attempt.CapabilityVersionID) {
		return "price_definition_unavailable"
	}
	cost, overflow := calculateInferencePrice(*price.PriceDefinition, admission.BatchItems, admission.ReservedInputTokens, admission.ReservedOutputTokens)
	if overflow {
		return "cost_overflow"
	}
	if admission.ReservedCostMicros != 0 && admission.ReservedCostMicros != cost {
		return "invalid_reservation"
	}
	attempt.PriceDefinitionVersionID = price.ID
	attempt.ReservedCostMicros = cost
	attempt.ChargedCostMicros = cost
	return ""
}

func calculateInferencePrice(price inference.PriceDefinitionVersionContract, batchItems, inputTokens, outputTokens int64) (int64, bool) {
	if batchItems < 0 || inputTokens < 0 || outputTokens < 0 {
		return 0, true
	}
	maxInt := int64(^uint64(0) >> 1)
	if price.BatchItemMicros > 0 && batchItems > maxInt/price.BatchItemMicros {
		return maxInt, true
	}
	cost := price.FixedRequestMicros + batchItems*price.BatchItemMicros
	if cost < price.FixedRequestMicros {
		return maxInt, true
	}
	inputCost, err := ceilMulPerMillion(inputTokens, price.InputMicrosPerMillionTokens)
	if err != nil || cost > maxInt-inputCost {
		return maxInt, true
	}
	cost += inputCost
	outputCost, err := ceilMulPerMillion(outputTokens, price.OutputMicrosPerMillionTokens)
	if err != nil || cost > maxInt-outputCost {
		return maxInt, true
	}
	return cost + outputCost, false
}

func reserveInferenceAttemptBudget(state inferenceControlState, budget inference.InferenceBudgetPolicyVersion, admission inferenceAttemptAdmission, attempt *inference.InferenceAttempt, at time.Time) string {
	if !stringSliceContains(budget.Operations, admission.Operation) || !workloadModeContains(budget.UsageModes, admission.UsageMode) {
		return "budget_policy_incompatible"
	}
	limits := budget.Limits
	if admission.BatchItems <= 0 || (limits.BatchingMode == "SINGLE" && admission.BatchItems != 1) || (limits.MaximumBatchItems > 0 && admission.BatchItems > limits.MaximumBatchItems) {
		return "batch_limit_exceeded"
	}
	if admission.ReservedInputTokens < 0 || admission.ReservedOutputTokens < 0 || admission.ReservedProviderMillis <= 0 || admission.ReservedProviderMillis > maxInferenceProviderMillis || attempt.ReservedCostMicros < 0 {
		return "invalid_reservation"
	}
	if limitExceeded(0, admission.ReservedInputTokens, limits.MaximumInputTokensPerRequest) {
		return "input_tokens_per_request_exceeded"
	}
	if limitExceeded(0, admission.ReservedOutputTokens, limits.MaximumOutputTokensPerRequest) {
		return "output_tokens_per_request_exceeded"
	}
	if limitExceeded(0, admission.ReservedProviderMillis, limits.MaximumProviderMillisPerRequest) {
		return "provider_time_per_request_exceeded"
	}
	usage, _, _ := inferenceAttemptBudgetUsage(state, budget.ID, admission.WorkloadScope)
	newRequest := true
	for _, existing := range state.InferenceAttempts {
		if existing.BudgetPolicyVersionID == budget.ID && existing.WorkloadScope == admission.WorkloadScope && existing.RequestID == admission.RequestID && existing.State != inference.InferenceAttemptDenied {
			newRequest = false
			break
		}
	}
	if newRequest && limitExceeded(usage.Requests, 1, limits.MaximumRequests) {
		return "request_limit_exhausted"
	}
	if limitExceeded(usage.Attempts, 1, limits.MaximumAttempts) {
		return "attempt_limit_exhausted"
	}
	if attempt.Retry && limitExceeded(usage.RetryAttempts, 1, limits.MaximumRetryAttempts) {
		return "retry_limit_exhausted"
	}
	if limitExceeded(usage.ActiveProviderCalls, 1, limits.MaximumConcurrentProviderCalls) {
		return "concurrency_limit_exhausted"
	}
	if limitExceeded(usage.InputTokens, admission.ReservedInputTokens, limits.MaximumInputTokens) {
		return "input_token_limit_exhausted"
	}
	if limitExceeded(usage.OutputTokens, admission.ReservedOutputTokens, limits.MaximumOutputTokens) {
		return "output_token_limit_exhausted"
	}
	if limitExceeded(usage.ProviderMillis, admission.ReservedProviderMillis, limits.MaximumProviderMillis) {
		return "provider_time_limit_exhausted"
	}
	if limitExceeded(usage.EstimatedCostMicros, attempt.ReservedCostMicros, limits.MaximumEstimatedCostMicros) {
		return "cost_limit_exhausted"
	}
	return ""
}

func inferenceAttemptBudgetUsage(state inferenceControlState, budgetID string, workload inference.InferenceWorkloadScope) (inference.BudgetUsage, time.Time, time.Time) {
	requests := map[string]bool{}
	var usage inference.BudgetUsage
	var start, end time.Time
	for _, item := range state.InferenceAttempts {
		if item.BudgetPolicyVersionID != budgetID || item.WorkloadScope != workload || item.State == inference.InferenceAttemptDenied {
			continue
		}
		requests[item.RequestID] = true
		usage.Attempts++
		if item.Retry {
			usage.RetryAttempts++
		}
		usage.BatchItems, usage.AccountingOverflow = saturatingBudgetAddTracked(usage.BatchItems, item.BatchItems, usage.AccountingOverflow)
		if item.State == inference.InferenceAttemptBudgetReserved || item.State == inference.InferenceAttemptProviderStarted || item.State == inference.InferenceAttemptAmbiguous {
			usage.ActiveProviderCalls++
		}
		if item.State == inference.InferenceAttemptAmbiguous {
			usage.AmbiguousAttempts++
		}
		usage.InputTokens, usage.AccountingOverflow = saturatingBudgetAddTracked(usage.InputTokens, item.InputTokens, usage.AccountingOverflow)
		usage.OutputTokens, usage.AccountingOverflow = saturatingBudgetAddTracked(usage.OutputTokens, item.OutputTokens, usage.AccountingOverflow)
		usage.ProviderMillis, usage.AccountingOverflow = saturatingBudgetAddTracked(usage.ProviderMillis, item.ProviderMillis, usage.AccountingOverflow)
		usage.EstimatedCostMicros, usage.AccountingOverflow = saturatingBudgetAddTracked(usage.EstimatedCostMicros, item.ChargedCostMicros, usage.AccountingOverflow)
		if start.IsZero() || item.AdmittedTime.Before(start) {
			start = item.AdmittedTime
		}
		if item.UpdateTime.After(end) {
			end = item.UpdateTime
		}
	}
	usage.Requests = int64(len(requests))
	return usage, start, end
}

func selectInferenceRouteTarget(profile inference.InferenceProfileVersion, priority uint32) (inference.RouteTarget, bool) {
	for _, target := range profile.RoutePolicy.OrderedTargets {
		if priority == 0 || target.Priority == priority {
			return target, true
		}
	}
	return inference.RouteTarget{}, false
}

func attemptsForLogicalRequest(state inferenceControlState, admission inferenceAttemptAdmission) []inference.InferenceAttempt {
	items := make([]inference.InferenceAttempt, 0)
	for _, item := range state.InferenceAttempts {
		if item.RequestID == admission.RequestID && item.ResourceScope == admission.ResourceScope && item.WorkloadScope == admission.WorkloadScope && item.ProfileVersionID == admission.ProfileVersionID && item.State != inference.InferenceAttemptDenied {
			items = append(items, item)
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].AdmittedTime.Before(items[j].AdmittedTime) })
	return items
}

func selectInferenceCredentialGrant(state inferenceControlState, admission inferenceAttemptAdmission, attempt inference.InferenceAttempt, at time.Time) (inference.InferenceCredentialGrant, bool) {
	items := make([]inference.InferenceCredentialGrant, 0)
	for _, grant := range state.CredentialGrants {
		if inferenceCredentialGrantMatches(grant, admission, attempt, at) {
			items = append(items, grant)
		}
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Priority != items[j].Priority {
			return items[i].Priority > items[j].Priority
		}
		return items[i].ID < items[j].ID
	})
	if len(items) == 0 {
		return inference.InferenceCredentialGrant{}, false
	}
	return items[0], true
}

func inferenceCredentialGrantMatches(grant inference.InferenceCredentialGrant, admission inferenceAttemptAdmission, attempt inference.InferenceAttempt, at time.Time) bool {
	if grant.State != inference.InferenceAuthorizationActive || (!grant.ExpireTime.IsZero() && !at.Before(grant.ExpireTime)) || grant.CredentialID != attempt.CredentialID || !inferenceScopeContains(grant.ResourceScope, admission.ResourceScope) || !inferenceWorkloadScopeMatches(grant.WorkloadScope, admission.WorkloadScope) || !stringListContainsExact(grant.Operations, admission.Operation) || !workloadModeContains(grant.UsageModes, admission.UsageMode) || !inferenceActorPrincipalListContains(grant.ActorPrincipalIDs, admission.ActorPrincipalID) {
		return false
	}
	if admission.OnBehalfOfPrincipalID != "" && !stringListContainsExact(grant.OnBehalfOfPrincipalIDs, admission.OnBehalfOfPrincipalID) {
		return false
	}
	if len(grant.ProfileVersionIDs) > 0 && !stringListContainsExact(grant.ProfileVersionIDs, attempt.ProfileVersionID) {
		return false
	}
	return len(grant.CapabilityVersionIDs) == 0 || stringListContainsExact(grant.CapabilityVersionIDs, attempt.CapabilityVersionID)
}

func evaluateInferenceAuthorizationPolicies(state inferenceControlState, admission inferenceAttemptAdmission, attempt inference.InferenceAttempt, endpoint inference.InferenceCatalogVersion, at time.Time) ([]string, string) {
	matched := make([]inference.InferenceAuthorizationPolicy, 0)
	for _, policy := range state.AuthorizationPolicies {
		if inferenceAuthorizationPolicyMatches(policy, admission, attempt, at) {
			matched = append(matched, policy)
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		if matched[i].Priority != matched[j].Priority {
			return matched[i].Priority > matched[j].Priority
		}
		return matched[i].ID < matched[j].ID
	})
	if len(matched) == 0 {
		return nil, "authorization_policy_unavailable"
	}
	ids := make([]string, 0, len(matched))
	hasAllow := false
	for _, policy := range matched {
		ids = append(ids, policy.ID)
		if policy.NoInference || policy.Action == inference.InferencePolicyDeny {
			return ids, "authorization_policy_denied"
		}
		hasAllow = true
		if policy.PrivacyRequirement.RequireLocalEndpoint && endpoint.Endpoint.NetworkClass != "LOCAL" {
			return ids, "authorization_policy_requires_local_endpoint"
		}
		if policy.PrivacyRequirement.DisallowThirdParty && endpoint.Endpoint.PrivacyClass == "THIRD_PARTY" {
			return ids, "authorization_policy_disallows_third_party"
		}
		if len(policy.PrivacyRequirement.AllowedPrivacyClasses) > 0 && !stringListContainsExact(policy.PrivacyRequirement.AllowedPrivacyClasses, endpoint.Endpoint.PrivacyClass) {
			return ids, "authorization_policy_privacy_class_denied"
		}
		if policy.MaximumInputTokens > 0 && admission.ReservedInputTokens > int64(policy.MaximumInputTokens) {
			return ids, "authorization_policy_input_token_limit"
		}
		if policy.MaximumOutputTokens > 0 && admission.ReservedOutputTokens > int64(policy.MaximumOutputTokens) {
			return ids, "authorization_policy_output_token_limit"
		}
		if policy.MaximumRequestsPerRun > 0 && inferencePolicyRunRequestCount(state, policy.ID, admission.WorkloadScope) >= int64(policy.MaximumRequestsPerRun) {
			return ids, "authorization_policy_request_limit"
		}
	}
	if !hasAllow {
		return ids, "authorization_policy_unavailable"
	}
	return ids, ""
}

func inferenceAuthorizationPolicyMatches(policy inference.InferenceAuthorizationPolicy, admission inferenceAttemptAdmission, attempt inference.InferenceAttempt, at time.Time) bool {
	if policy.State != inference.InferenceAuthorizationActive || (!policy.ExpireTime.IsZero() && !at.Before(policy.ExpireTime)) || !inferenceScopeContains(policy.ResourceScope, admission.ResourceScope) || !inferenceWorkloadScopeMatches(policy.WorkloadScope, admission.WorkloadScope) {
		return false
	}
	if len(policy.Operations) > 0 && !stringListContainsExact(policy.Operations, admission.Operation) {
		return false
	}
	if len(policy.UsageModes) > 0 && !workloadModeContains(policy.UsageModes, admission.UsageMode) {
		return false
	}
	if len(policy.ProfileVersionIDs) > 0 && !stringListContainsExact(policy.ProfileVersionIDs, attempt.ProfileVersionID) {
		return false
	}
	if len(policy.EndpointVersionIDs) > 0 && !stringListContainsExact(policy.EndpointVersionIDs, attempt.EndpointVersionID) {
		return false
	}
	if len(policy.ModelVersionIDs) > 0 && !stringListContainsExact(policy.ModelVersionIDs, attempt.ModelVersionID) {
		return false
	}
	if len(policy.CapabilityVersionIDs) > 0 && !stringListContainsExact(policy.CapabilityVersionIDs, attempt.CapabilityVersionID) {
		return false
	}
	if len(policy.DataClasses) > 0 && !stringSetContainsAll(admission.DataClasses, policy.DataClasses) {
		return false
	}
	return true
}

func inferencePolicyRunRequestCount(state inferenceControlState, policyID string, workload inference.InferenceWorkloadScope) int64 {
	requests := map[string]bool{}
	for _, item := range state.InferenceAttempts {
		if item.State != inference.InferenceAttemptDenied && inferenceWorkloadScopesEqual(item.WorkloadScope, workload) && stringSliceContains(item.AuthorizationPolicyIDs, policyID) {
			requests[item.RequestID] = true
		}
	}
	return int64(len(requests))
}

func inferenceWorkloadScopeMatches(selector, actual inference.InferenceWorkloadScope) bool {
	if !inferenceScopeContains(selector.ResourceScope, actual.ResourceScope) {
		return false
	}
	return optionalPrincipalIDMatches(selector.PrincipalID, actual.PrincipalID) && optionalStringMatches(selector.DefinitionVersionID, actual.DefinitionVersionID) && optionalStringMatches(selector.ProcedureID, actual.ProcedureID) && optionalStringMatches(selector.AutomationID, actual.AutomationID) && optionalStringMatches(selector.InvocationID, actual.InvocationID) && optionalStringMatches(selector.RunID, actual.RunID)
}

func optionalPrincipalIDMatches(selector, actual string) bool {
	return selector == "" || canonicalizeManagedInferencePrincipal(selector) == canonicalizeManagedInferencePrincipal(actual)
}

func inferenceActorPrincipalListContains(values []string, target string) bool {
	canonicalTarget := canonicalizeManagedInferencePrincipal(target)
	for _, value := range values {
		if canonicalizeManagedInferencePrincipal(value) == canonicalTarget {
			return true
		}
	}
	return false
}

func inferenceWorkloadScopesEqual(left, right inference.InferenceWorkloadScope) bool {
	left.PrincipalID = canonicalizeManagedInferencePrincipal(left.PrincipalID)
	right.PrincipalID = canonicalizeManagedInferencePrincipal(right.PrincipalID)
	return left == right
}

func optionalStringMatches(selector, actual string) bool { return selector == "" || selector == actual }

func workloadModeContains(values []inference.WorkloadMode, target inference.WorkloadMode) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func stringSetContainsAll(actual, required []string) bool {
	actual = normalizeAuthorizationStrings(actual)
	for _, value := range required {
		if !stringListContainsExact(actual, value) {
			return false
		}
	}
	return true
}

func stringSliceContains(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func sameStringSet(a, b []string) bool {
	a, b = normalizeAuthorizationStrings(a), normalizeAuthorizationStrings(b)
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		if a[index] != b[index] {
			return false
		}
	}
	return true
}

func applyInferenceAttemptCompletion(item *inference.InferenceAttempt, completion inferenceAttemptCompletion, at time.Time) {
	item.State = completion.State
	item.CompletedTime = at
	item.ProviderRequestID = completion.ProviderRequestID
	item.ErrorReason = completion.ErrorReason
	item.OutcomeKnown = completion.OutcomeKnown
	item.UsageKnown = completion.UsageKnown && completion.OutcomeKnown
	item.ProviderDurationKnown = completion.ProviderDurationKnown && completion.OutcomeKnown
	if item.State == inference.InferenceAttemptAmbiguous {
		item.OutcomeKnown, item.UsageKnown, item.ProviderDurationKnown = false, false, false
	}
	if !item.ProviderStartFenced {
		item.OutcomeKnown, item.UsageKnown, item.ProviderDurationKnown = true, true, true
		item.InputTokens, item.OutputTokens, item.ProviderMillis, item.ChargedCostMicros = 0, 0, 0, 0
	} else {
		if item.UsageKnown {
			item.InputTokens, item.OutputTokens, item.ChargedCostMicros = completion.InputTokens, completion.OutputTokens, completion.ChargedCostMicros
		}
		if item.ProviderDurationKnown {
			item.ProviderMillis = completion.ProviderMillis
		}
	}
	if item.ProviderStartFenced && ((item.UsageKnown && (item.InputTokens > item.ReservedInputTokens || item.OutputTokens > item.ReservedOutputTokens || item.ChargedCostMicros > item.ReservedCostMicros)) || (item.ProviderDurationKnown && item.ProviderMillis > item.ReservedProviderMillis)) {
		item.ErrorReason = "reservation_exceeded"
	}
	if item.SanitizedEvidence == nil {
		item.SanitizedEvidence = map[string]string{}
	}
	if completion.TokenCountSource != "" {
		item.SanitizedEvidence["token_count_source"] = completion.TokenCountSource
	}
	if completion.ErrorReason != "" {
		item.SanitizedEvidence["outcome_class"] = completion.ErrorReason
	}
}

func appendInferenceAttemptEvent(state *inferenceControlState, item *inference.InferenceAttempt, at time.Time) {
	state.InferenceAttemptSequence++
	item.Sequence = state.InferenceAttemptSequence
	snapshot := cloneInferenceAttempt(*item)
	state.InferenceAttemptEvents = append(state.InferenceAttemptEvents, inference.InferenceAttemptEvent{Sequence: item.Sequence, AttemptID: item.ID, State: item.State, Attempt: snapshot, RecordedAt: at})
}

func normalizeInferenceAttemptAdmission(item *inferenceAttemptAdmission) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "inference attempt admission is required")
	}
	item.AttemptID = strings.TrimSpace(item.AttemptID)
	item.RequestID = strings.TrimSpace(item.RequestID)
	item.ActorPrincipalID = strings.TrimSpace(item.ActorPrincipalID)
	item.OnBehalfOfPrincipalID = strings.TrimSpace(item.OnBehalfOfPrincipalID)
	item.Operation = strings.ToLower(strings.TrimSpace(item.Operation))
	item.UsageMode = inference.WorkloadMode(strings.ToUpper(strings.TrimSpace(string(item.UsageMode))))
	item.ProfileVersionID = strings.TrimSpace(item.ProfileVersionID)
	item.DataClasses = normalizeAuthorizationStrings(item.DataClasses)
	for _, dataClass := range item.DataClasses {
		if len(dataClass) > 128 || !boundedPrintable(dataClass) {
			return status.Error(codes.InvalidArgument, "inference attempt data class is invalid")
		}
	}
	item.PreflightDenialReason = strings.ToLower(strings.TrimSpace(item.PreflightDenialReason))
	if item.PreflightDenialReason != "" && !managedAdmissionBudgetDenial(item.PreflightDenialReason) {
		return status.Error(codes.InvalidArgument, "inference attempt preflight denial reason is invalid")
	}
	if err := validateAuthorizationUUIDs([]string{item.AttemptID, item.RequestID, item.ProfileVersionID}, nonEmptyAuthorizationValues(item.OnBehalfOfPrincipalID)); err != nil {
		return err
	}
	if err := validateInferenceActorPrincipalID(item.ActorPrincipalID); err != nil {
		return err
	}
	if err := validateInferenceScope(item.ResourceScope); err != nil {
		return err
	}
	if item.WorkloadScope.ResourceScope == (inference.ResourceScope{}) {
		item.WorkloadScope.ResourceScope = item.ResourceScope
	}
	if item.WorkloadScope.PrincipalID == "" {
		item.WorkloadScope.PrincipalID = item.ActorPrincipalID
	}
	if err := normalizeInferenceWorkloadScope(item.ResourceScope, &item.WorkloadScope); err != nil {
		return err
	}
	if item.WorkloadScope.PrincipalID != item.ActorPrincipalID {
		return status.Error(codes.InvalidArgument, "inference attempt workload principal must equal the actor principal")
	}
	if err := validateAuthorizationOperations([]string{item.Operation}); err != nil {
		return err
	}
	if err := validateWorkloadModes([]inference.WorkloadMode{item.UsageMode}); err != nil {
		return err
	}
	if item.BatchItems <= 0 || item.ReservedInputTokens < 0 || item.ReservedOutputTokens < 0 || item.ReservedProviderMillis <= 0 || item.ReservedProviderMillis > maxInferenceProviderMillis || item.ReservedCostMicros < 0 {
		return status.Error(codes.InvalidArgument, "inference attempt reservation is invalid")
	}
	return nil
}

func normalizeInferenceAttemptCompletion(item *inferenceAttemptCompletion) error {
	if item == nil {
		return status.Error(codes.InvalidArgument, "inference attempt completion is required")
	}
	switch item.State {
	case inference.InferenceAttemptSucceeded, inference.InferenceAttemptFailed, inference.InferenceAttemptCancelled, inference.InferenceAttemptAmbiguous:
	default:
		return status.Error(codes.InvalidArgument, "inference attempt terminal state is invalid")
	}
	if item.State == inference.InferenceAttemptSucceeded && !item.OutcomeKnown {
		return status.Error(codes.InvalidArgument, "successful inference attempts require a known outcome")
	}
	if item.State != inference.InferenceAttemptAmbiguous && !item.OutcomeKnown {
		return status.Error(codes.InvalidArgument, "unknown provider outcomes must be recorded as ambiguous")
	}
	if item.InputTokens < 0 || item.OutputTokens < 0 || item.ProviderMillis < 0 || item.ChargedCostMicros < 0 {
		return status.Error(codes.InvalidArgument, "inference attempt completion counters cannot be negative")
	}
	item.ProviderRequestID = strings.TrimSpace(item.ProviderRequestID)
	if len(item.ProviderRequestID) > 256 || !boundedPrintable(item.ProviderRequestID) {
		return status.Error(codes.InvalidArgument, "inference provider request id is invalid")
	}
	item.ErrorReason = sanitizeInferenceAttemptReason(item.ErrorReason)
	item.TokenCountSource = strings.ToLower(strings.TrimSpace(item.TokenCountSource))
	if item.TokenCountSource != "" && item.TokenCountSource != "provider_reported" && item.TokenCountSource != "deterministic" && item.TokenCountSource != "unavailable" {
		return status.Error(codes.InvalidArgument, "inference attempt token count source is invalid")
	}
	return nil
}

func sanitizeInferenceAttemptReason(value string) string {
	value = strings.ToLower(strings.TrimSpace(value))
	switch value {
	case "", "succeeded", "cancelled", "provider_not_started", "provider_outcome_ambiguous", "authorization_revoked", "authorization_fence_failed", "provider_start_fence_failed", "secret_resolution_failed", "provider_deadline_exhausted", "provider_transport_error", "provider_rate_limited", "provider_unavailable", "provider_rejected", "route_contract_unavailable", "connector_error", "invalid_provider_response", "result_persistence_failed", "reservation_exceeded":
		return value
	default:
		return "connector_error"
	}
}

func boundedPrintable(value string) bool {
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func isTerminalInferenceAttemptState(value inference.InferenceAttemptState) bool {
	switch value {
	case inference.InferenceAttemptSucceeded, inference.InferenceAttemptFailed, inference.InferenceAttemptCancelled, inference.InferenceAttemptAmbiguous, inference.InferenceAttemptDenied:
		return true
	default:
		return false
	}
}

func inferenceAttemptAuthorizationEvidence(state inferenceControlState, item inference.InferenceAttempt) string {
	spaceToken := state.SpaceAuthorizationTokens[item.WorkloadScope.ResourceScope.SpaceID]
	return inferenceControlHash(struct {
		GlobalToken, SpaceToken, GrantID string
		PolicyIDs                        []string
	}{state.AuthorizationRevisionToken, spaceToken, item.CredentialGrantID, item.AuthorizationPolicyIDs})
}

func (m *Module) decryptInferenceAttemptSecret(ctx context.Context, attempt inference.InferenceAttempt) ([]byte, error) {
	if attempt.CredentialID == "" {
		return nil, nil
	}
	m.controlMu.RLock()
	credential, ok := m.controlState.Credentials[attempt.CredentialID]
	secret, secretOK := m.controlState.CredentialSecretVersions[credentialSecretVersionKey(attempt.CredentialID, attempt.CredentialSecretVersion)]
	m.controlMu.RUnlock()
	if !ok || credential.AuthType == inference.CredentialAuthNone {
		return nil, nil
	}
	if !secretOK || attempt.CredentialSecretVersion == 0 || m.encryption == nil || !m.encryption.Enabled() {
		return nil, status.Error(codes.FailedPrecondition, "inference credential secret version is unavailable")
	}
	plain, err := m.encryption.DecryptRecord(ctx, secret.Ciphertext, inferenceCredentialSecretAAD(secret.CredentialID, secret.Version))
	if err != nil {
		return nil, status.Error(codes.FailedPrecondition, "inference credential secret version could not be decrypted")
	}
	digest := sha256.Sum256(plain)
	expected, decodeErr := hex.DecodeString(secret.SecretCommitment)
	if decodeErr != nil || len(expected) != len(digest) || subtle.ConstantTimeCompare(expected, digest[:]) != 1 {
		zeroCredentialBytes(plain)
		return nil, status.Error(codes.FailedPrecondition, "inference credential secret version commitment is invalid")
	}
	return plain, nil
}

func cloneInferenceAttempt(item inference.InferenceAttempt) inference.InferenceAttempt {
	item.AuthorizationPolicyIDs = append([]string(nil), item.AuthorizationPolicyIDs...)
	item.DataClasses = append([]string(nil), item.DataClasses...)
	item.SanitizedEvidence = cloneControlLabels(item.SanitizedEvidence)
	return item
}

func cloneInferenceAttemptEvent(item inference.InferenceAttemptEvent) inference.InferenceAttemptEvent {
	item.Attempt = cloneInferenceAttempt(item.Attempt)
	return item
}

func inferenceAttemptCursorMaterial(state inferenceControlState, scope inference.ResourceScope, sequence uint64) (string, error) {
	if sequence == 0 {
		return "origin", nil
	}
	if sequence > state.InferenceAttemptSequence {
		return "", status.Error(codes.InvalidArgument, "inference attempt watch cursor sequence is invalid")
	}
	for _, event := range state.InferenceAttemptEvents {
		if event.Sequence == sequence {
			if event.Attempt.ResourceScope != scope {
				return "", status.Error(codes.InvalidArgument, "inference attempt watch cursor scope is invalid")
			}
			return event.Attempt.AuthorizationRevisionToken, nil
		}
	}
	return "", status.Error(codes.FailedPrecondition, "inference attempt watch cursor is no longer retained")
}

func inferenceAttemptCursorToken(scope inference.ResourceScope, sequence uint64, expires time.Time, material string) string {
	return inferenceControlHash(struct {
		Version  string
		Scope    inference.ResourceScope
		Sequence uint64
		Expires  int64
		Material string
	}{"inference-attempt-watch-v1", scope, sequence, expires.UnixNano(), material})
}

func validateInferenceAttemptState(state inferenceControlState) error {
	if len(state.InferenceAttempts) > maxAuthoritativeInferenceAttempts || len(state.InferenceAttemptEvents) > maxAuthoritativeInferenceAttemptEvents {
		return fmt.Errorf("inference attempt retention capacity is exceeded")
	}
	latest := map[string]inference.InferenceAttempt{}
	previous := uint64(0)
	for index, event := range state.InferenceAttemptEvents {
		if event.Sequence != uint64(index+1) || event.Sequence <= previous || event.Sequence > state.InferenceAttemptSequence || event.AttemptID != event.Attempt.ID || event.State != event.Attempt.State || event.Attempt.Sequence != event.Sequence || event.RecordedAt.IsZero() || validateInferenceAttemptSnapshot(event.Attempt, state.Revision) != nil {
			return fmt.Errorf("inference attempt event %d is invalid", event.Sequence)
		}
		previous = event.Sequence
		latest[event.AttemptID] = event.Attempt
	}
	if (len(state.InferenceAttemptEvents) == 0 && state.InferenceAttemptSequence != 0) || (len(state.InferenceAttemptEvents) > 0 && previous != state.InferenceAttemptSequence) {
		return fmt.Errorf("inference attempt sequence watermark is invalid")
	}
	for id, item := range state.InferenceAttempts {
		if id != item.ID || validateInferenceAttemptSnapshot(item, state.Revision) != nil {
			return fmt.Errorf("inference attempt %s has invalid identity, revision or evidence", id)
		}
		if inferenceControlHash(latest[id]) != inferenceControlHash(item) {
			return fmt.Errorf("inference attempt %s does not match its latest event", id)
		}
		if item.PriceDefinitionVersionID != "" {
			price, ok := state.CatalogVersions[item.PriceDefinitionVersionID]
			budget, budgetOK := state.BudgetPolicyVersions[item.BudgetPolicyVersionID]
			if !ok || !budgetOK || price.Kind != inference.CatalogResourcePriceDefinition || price.PriceDefinition == nil || budget.Limits.PriceDefinitionVersionID != price.ID || !stringListContainsExact(price.PriceDefinition.CapabilityVersionIDs, item.CapabilityVersionID) {
				return fmt.Errorf("inference attempt %s has invalid price definition evidence", id)
			}
			reserved, overflow := calculateInferencePrice(*price.PriceDefinition, item.BatchItems, item.ReservedInputTokens, item.ReservedOutputTokens)
			if overflow || reserved != item.ReservedCostMicros {
				return fmt.Errorf("inference attempt %s has invalid reserved cost", id)
			}
			if item.ProviderStartFenced && item.UsageKnown {
				charged, chargedOverflow := calculateInferencePrice(*price.PriceDefinition, item.BatchItems, item.InputTokens, item.OutputTokens)
				if chargedOverflow {
					charged = int64(^uint64(0) >> 1)
				}
				if charged != item.ChargedCostMicros {
					return fmt.Errorf("inference attempt %s has invalid charged cost", id)
				}
			}
		}
		if item.State == inference.InferenceAttemptProviderStarted && (!item.ProviderStartFenced || item.ProviderStartTime.IsZero()) {
			return fmt.Errorf("inference attempt %s has invalid provider-start evidence", id)
		}
		if isTerminalInferenceAttemptState(item.State) && item.CompletedTime.IsZero() {
			return fmt.Errorf("terminal inference attempt %s is missing completion time", id)
		}
	}
	if len(latest) != len(state.InferenceAttempts) {
		return fmt.Errorf("inference attempt events contain orphan attempts")
	}
	return nil
}

func validateInferenceAttemptSnapshot(item inference.InferenceAttempt, stateRevision uint64) error {
	if _, err := uuid.Parse(item.ID); err != nil {
		return err
	}
	if _, err := uuid.Parse(item.RequestID); err != nil {
		return err
	}
	if err := validateInferenceActorPrincipalID(item.ActorPrincipalID); err != nil {
		return err
	}
	if _, err := uuid.Parse(item.ProfileVersionID); err != nil {
		return err
	}
	if err := validateInferenceScope(item.ResourceScope); err != nil {
		return err
	}
	workload := item.WorkloadScope
	if err := normalizeInferenceWorkloadScope(item.ResourceScope, &workload); err != nil || workload != item.WorkloadScope {
		return fmt.Errorf("invalid inference attempt workload scope")
	}
	if err := validateAuthorizationOperations([]string{item.Operation}); err != nil {
		return err
	}
	if err := validateWorkloadModes([]inference.WorkloadMode{item.UsageMode}); err != nil {
		return err
	}
	if item.Sequence == 0 || item.CreateRevision == 0 || item.UpdateRevision < item.CreateRevision || item.UpdateRevision > stateRevision || item.AdmittedTime.IsZero() || item.UpdateTime.Before(item.AdmittedTime) || !validOpaqueInferenceAuthorizationToken(item.AuthorizationRevisionToken) || !validInferenceAttemptEvidence(item.SanitizedEvidence) || !sameStringSet(item.DataClasses, normalizeAuthorizationStrings(item.DataClasses)) || item.BatchItems <= 0 || item.ReservedInputTokens < 0 || item.ReservedOutputTokens < 0 || item.ReservedProviderMillis <= 0 || item.ReservedCostMicros < 0 || item.InputTokens < 0 || item.OutputTokens < 0 || item.ProviderMillis < 0 || item.ChargedCostMicros < 0 {
		return fmt.Errorf("invalid inference attempt counters or revisions")
	}
	switch item.State {
	case inference.InferenceAttemptBudgetReserved, inference.InferenceAttemptProviderStarted, inference.InferenceAttemptSucceeded, inference.InferenceAttemptFailed, inference.InferenceAttemptCancelled, inference.InferenceAttemptAmbiguous, inference.InferenceAttemptDenied:
	default:
		return fmt.Errorf("invalid inference attempt state")
	}
	if item.ProviderStartFenced && item.ProviderStartTime.IsZero() {
		return fmt.Errorf("invalid inference attempt provider-start fence")
	}
	if !item.ProviderStartFenced && !item.ProviderStartTime.IsZero() {
		return fmt.Errorf("unfenced inference attempt has a provider-start time")
	}
	if isTerminalInferenceAttemptState(item.State) && item.CompletedTime.IsZero() {
		return fmt.Errorf("terminal inference attempt is missing completion time")
	}
	if !isTerminalInferenceAttemptState(item.State) && !item.CompletedTime.IsZero() {
		return fmt.Errorf("non-terminal inference attempt has a completion time")
	}
	if len(item.ProviderRequestID) > 256 || !boundedPrintable(item.ProviderRequestID) {
		return fmt.Errorf("invalid inference provider request id")
	}
	return nil
}

func validInferenceAttemptEvidence(values map[string]string) bool {
	if len(values) > 8 {
		return false
	}
	allowed := map[string]bool{"route_priority": true, "retry_index": true, "batch_items": true, "credential_secret_version": true, "denial_reason": true, "outcome_class": true, "token_count_source": true}
	for key, value := range values {
		if !allowed[key] || len(value) > 128 || !boundedPrintable(value) {
			return false
		}
	}
	return true
}

func inferenceAttemptCredentialReferenced(state inferenceControlState, credentialID string) bool {
	for _, item := range state.InferenceAttempts {
		if item.CredentialID == credentialID && !isTerminalInferenceAttemptState(item.State) {
			return true
		}
	}
	return false
}
