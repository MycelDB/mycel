package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	domainsemantic "github.com/myceldb/mycel/internal/semantic/model"
	domainspace "github.com/myceldb/mycel/internal/space/model"
)

type semanticObservabilityTestObserver struct {
	work    map[string]uint64
	retries []string
}

func (o *semanticObservabilityTestObserver) SetManagedGenerationWork(state string, count uint64) {
	if o.work == nil {
		o.work = map[string]uint64{}
	}
	o.work[state] = count
}

func (o *semanticObservabilityTestObserver) ObserveManagedGenerationRetry(reason string) {
	o.retries = append(o.retries, reason)
}

func TestManagedGenerationObservabilityAggregatesBacklogWithoutIdentities(t *testing.T) {
	module := NewModule()
	observer := &semanticObservabilityTestObserver{}
	module.SetObservabilityObserver(observer)
	future := time.Now().UTC().Add(time.Minute)
	spaceOne, spaceTwo := domainspace.SpaceID(uuid.New()), domainspace.SpaceID(uuid.New())
	module.observeManagedGenerationWork(spaceOne, []domainsemantic.SemanticDirtyWorkItem{
		{Status: domainsemantic.SemanticDirtyWorkStatusPending},
		{Status: domainsemantic.SemanticDirtyWorkStatusPending, EarliestRunAt: &future},
		{Status: domainsemantic.SemanticDirtyWorkStatusRunning},
	})
	module.observeManagedGenerationWork(spaceTwo, []domainsemantic.SemanticDirtyWorkItem{
		{Status: domainsemantic.SemanticDirtyWorkStatusPending},
		{Status: domainsemantic.SemanticDirtyWorkStatusFailed},
	})
	if observer.work["pending"] != 2 || observer.work["retry_wait"] != 1 || observer.work["running"] != 1 || observer.work["failed"] != 1 {
		t.Fatalf("work observations=%v", observer.work)
	}
	module.ObserveManagedGenerationRetry("provider")
	if len(observer.retries) != 1 || observer.retries[0] != "provider" {
		t.Fatalf("retry observations=%v", observer.retries)
	}
}
