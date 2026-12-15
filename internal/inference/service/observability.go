package service

import (
	"context"
	"errors"
	"strings"

	"github.com/myceldb/mycel/internal/inference/connectors"
	inference "github.com/myceldb/mycel/internal/inference/model"
)

func (m *Module) observeInferenceAttemptTerminal(attempt inference.InferenceAttempt) {
	if !isTerminalInferenceAttemptState(attempt.State) || strings.TrimSpace(attempt.ID) == "" {
		return
	}
	m.observabilityMu.Lock()
	if m.observer == nil {
		m.observabilityMu.Unlock()
		return
	}
	if m.observedTerminals == nil {
		m.observedTerminals = map[string]struct{}{}
	}
	if _, ok := m.observedTerminals[attempt.ID]; ok {
		m.observabilityMu.Unlock()
		return
	}
	m.observedTerminals[attempt.ID] = struct{}{}
	observer := m.observer
	m.observabilityMu.Unlock()
	observer.ObserveInferenceAttempt(inferenceAttemptMetricMode(attempt), inferenceAttemptMetricOutcome(attempt))
}

func (m *Module) observeProviderRequest(operation inference.Operation, err error) {
	metricOperation := providerMetricOperation(operation)
	if metricOperation == "" {
		return
	}
	m.observabilityMu.Lock()
	observer := m.observer
	m.observabilityMu.Unlock()
	if observer != nil {
		observer.ObserveProviderRequest(metricOperation, providerMetricOutcome(err))
	}
}

func inferenceAttemptMetricMode(attempt inference.InferenceAttempt) string {
	if strings.TrimSpace(attempt.WorkloadScope.ProcedureID) != "" {
		return "procedure"
	}
	switch attempt.UsageMode {
	case inference.WorkloadManagedGeneration:
		return "managed_generation"
	case inference.WorkloadAutomation:
		return "automation"
	default:
		return "query"
	}
}

func inferenceAttemptMetricOutcome(attempt inference.InferenceAttempt) string {
	if strings.Contains(strings.ToLower(attempt.ErrorReason), "rate_limit") {
		return "rate_limited"
	}
	switch attempt.State {
	case inference.InferenceAttemptSucceeded:
		return "succeeded"
	case inference.InferenceAttemptCancelled:
		return "cancelled"
	case inference.InferenceAttemptAmbiguous:
		return "ambiguous"
	case inference.InferenceAttemptDenied:
		return "rejected"
	default:
		return "failed"
	}
}

func providerMetricOperation(operation inference.Operation) string {
	switch operation {
	case inference.OperationEmbeddings:
		return "embed"
	case inference.OperationChat:
		return "chat"
	case inference.OperationSummarize:
		return "summarize"
	case inference.OperationClassify:
		return "classify"
	default:
		return ""
	}
}

func providerMetricOutcome(err error) string {
	switch {
	case err == nil:
		return "succeeded"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	}
	var connectorErr connectors.ConnectorError
	if errors.As(err, &connectorErr) {
		code := strings.ToLower(strings.TrimSpace(connectorErr.Code))
		if connectorErr.StatusCode == 429 || strings.Contains(code, "rate_limit") {
			return "rate_limited"
		}
		if connectorErr.StatusCode >= 400 && connectorErr.StatusCode < 500 {
			return "refused"
		}
	}
	return "failed"
}
