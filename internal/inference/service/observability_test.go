package service

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/myceldb/mycel/internal/inference/connectors"
	inference "github.com/myceldb/mycel/internal/inference/model"
)

type inferenceTestObserver struct {
	mu       sync.Mutex
	attempts []string
	provider []string
}

func (o *inferenceTestObserver) ObserveInferenceAttempt(mode, outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.attempts = append(o.attempts, mode+":"+outcome)
}

func (o *inferenceTestObserver) ObserveProviderRequest(operation, outcome string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.provider = append(o.provider, operation+":"+outcome)
}

func (o *inferenceTestObserver) snapshot() ([]string, []string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.attempts...), append([]string(nil), o.provider...)
}

func TestInferenceAttemptObservabilityIsTerminalBoundedAndDeduplicated(t *testing.T) {
	module := NewModule()
	observer := &inferenceTestObserver{}
	module.SetObservabilityObserver(observer)
	module.observeInferenceAttemptTerminal(inference.InferenceAttempt{ID: "attempt-secret", State: inference.InferenceAttemptSucceeded, UsageMode: inference.WorkloadManagedGeneration})
	module.observeInferenceAttemptTerminal(inference.InferenceAttempt{ID: "attempt-secret", State: inference.InferenceAttemptSucceeded, UsageMode: inference.WorkloadManagedGeneration})
	module.observeInferenceAttemptTerminal(inference.InferenceAttempt{ID: "attempt-procedure", State: inference.InferenceAttemptAmbiguous, UsageMode: inference.WorkloadAutomation, WorkloadScope: inference.InferenceWorkloadScope{ProcedureID: "procedure-secret"}})
	module.observeInferenceAttemptTerminal(inference.InferenceAttempt{ID: "attempt-rate", State: inference.InferenceAttemptFailed, UsageMode: inference.WorkloadAutomation, ErrorReason: "provider_rate_limited"})
	attempts, _ := observer.snapshot()
	if want := []string{"managed_generation:succeeded", "procedure:ambiguous", "automation:rate_limited"}; !reflect.DeepEqual(attempts, want) {
		t.Fatalf("attempt observations=%v want=%v", attempts, want)
	}
	for _, event := range attempts {
		if event == "attempt-secret" || event == "procedure-secret" {
			t.Fatalf("observation leaked an identifier: %v", attempts)
		}
	}
}

func TestProviderObservabilityUsesClosedOutcomeClasses(t *testing.T) {
	module := NewModule()
	observer := &inferenceTestObserver{}
	module.SetObservabilityObserver(observer)
	module.observeProviderRequest(inference.OperationEmbeddings, nil)
	module.observeProviderRequest(inference.OperationChat, context.DeadlineExceeded)
	module.observeProviderRequest(inference.OperationSummarize, context.Canceled)
	module.observeProviderRequest(inference.OperationClassify, connectors.ConnectorError{Code: "rate_limited", StatusCode: 429, Err: errors.New("provider body secret")})
	module.observeProviderRequest(inference.OperationChat, connectors.ConnectorError{Code: "invalid_request", StatusCode: 400, Err: errors.New("provider body secret")})
	module.observeProviderRequest(inference.OperationImageAnalysis, errors.New("provider body secret"))
	_, provider := observer.snapshot()
	want := []string{"embed:succeeded", "chat:timeout", "summarize:cancelled", "classify:rate_limited", "chat:refused"}
	if !reflect.DeepEqual(provider, want) {
		t.Fatalf("provider observations=%v want=%v", provider, want)
	}
}
