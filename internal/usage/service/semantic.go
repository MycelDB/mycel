package service

import (
	"context"
	"crypto/sha256"
	"fmt"
)

func (m *Module) appendSemanticUsage(ctx context.Context, reader SemanticUsageReader, def MetricDefinition, semanticOnly bool, snapshot *Snapshot) {
	reading, blocker := readSemanticUsage(ctx, reader, snapshot.Scope, snapshot.DomainInclusion)
	if blocker != nil {
		snapshot.Blockers = append(snapshot.Blockers, *blocker)
		snapshot.QuotaSafeComplete = false
		if snapshot.State == AccountingStateReady {
			snapshot.State = reading.State
		}
		return
	}
	revision := semanticUsageRevision(reading)
	snapshot.Metrics = append(snapshot.Metrics, metricFromDefinition(def, reading.Value, reading.ObservedAt, revision))
	if semanticOnly {
		snapshot.ObservedAt, snapshot.Revision = reading.ObservedAt, revision
	} else {
		snapshot.Revision = combineSemanticUsageRevision(snapshot.Revision, revision)
		if !snapshot.ObservedAt.IsZero() && reading.ObservedAt.Before(snapshot.ObservedAt) {
			snapshot.ObservedAt = reading.ObservedAt
		}
	}
}

func (m *Module) applySemanticUsageHealth(ctx context.Context, reader SemanticUsageReader, health *Health) {
	inclusion := normalizeDomainInclusion(health.Scope, DomainInclusionRetainedAll)
	reading, blocker := readSemanticUsage(ctx, reader, health.Scope, inclusion)
	if blocker == nil {
		health.Revision.Sources = append(health.Revision.Sources, SourceRevision{Source: "semantic", Revision: reading.Revision})
		return
	}
	health.Blockers = append(health.Blockers, *blocker)
	health.QuotaSafeReady = false
	if health.State == AccountingStateReady {
		health.State = reading.State
	}
	switch reading.State {
	case AccountingStateRebuilding, AccountingStateReconciling:
		health.RebuildingScopeCount = max(health.RebuildingScopeCount, 1)
	case AccountingStateStale:
		health.StaleScopeCount = max(health.StaleScopeCount, 1)
	case AccountingStateDriftDetected:
		health.DriftScopeCount = max(health.DriftScopeCount, 1)
	}
}

func readSemanticUsage(ctx context.Context, reader SemanticUsageReader, scope Scope, inclusion DomainInclusionMode) (SemanticUsageReading, *Status) {
	reading := SemanticUsageReading{State: AccountingStateUnavailable}
	if reader != nil {
		var err error
		reading, err = reader.ReadSemanticUsage(ctx, scope, inclusion)
		if err != nil || ctx.Err() != nil {
			// Provider errors can contain paths or backend details. Report the
			// availability failure without leaking those details through usage.
			reading = SemanticUsageReading{State: AccountingStateUnavailable}
		}
	}
	if reading.State == AccountingStateReady && reading.Revision != "" && !reading.ObservedAt.IsZero() {
		return reading, nil
	}
	reason := StatusReasonMetricUnavailable
	switch reading.State {
	case AccountingStateRebuilding, AccountingStateReconciling:
		reason = StatusReasonCountersRebuilding
	case AccountingStateStale:
		reason = StatusReasonCounterStale
	case AccountingStateDriftDetected:
		reason = StatusReasonReconciliationDrift
	default:
		reading.State = AccountingStateUnavailable
	}
	return reading, &Status{Reason: reason, Severity: StatusSeverityBlocker, Message: firstNonEmpty(reading.Message, "complete semantic vector usage could not be verified"), Scope: scope, Metric: MetricSemanticLiveVectorRecordCount}
}

func semanticUsageRevision(reading SemanticUsageReading) Revision {
	return Revision{Token: reading.Revision, Sources: []SourceRevision{{Source: "semantic", Revision: reading.Revision}}}
}

func combineSemanticUsageRevision(base, semantic Revision) Revision {
	digest := sha256.Sum256([]byte(base.Token + "\n" + semantic.Token))
	return Revision{Token: fmt.Sprintf("usage+semantic:%x", digest), Sources: append(base.Sources, semantic.Sources...)}
}
