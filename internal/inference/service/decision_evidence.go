package service

import (
	"context"
	"reflect"
	"time"

	"github.com/google/uuid"
	domaininference "github.com/myceldb/mycel/internal/inference/model"
	inferenceruntime "github.com/myceldb/mycel/internal/inference/runtime"
	inferencestorage "github.com/myceldb/mycel/internal/inference/storage"
	"github.com/myceldb/mycel/internal/runtime/quiesce"
)

// decisionRecorder receives the result of a fresh evaluation, including its
// authorization revisions, before that evaluation's evidence is persisted.
type decisionRecorder func(context.Context, inferencestorage.SpaceManager, inferenceruntime.ResolveResult, domaininference.PolicyDecision) (domaininference.PolicyDecision, error)

func (m *Module) recheckDecisionRecorder(previous inferenceruntime.ResolveResult) decisionRecorder {
	return func(ctx context.Context, store inferencestorage.SpaceManager, current inferenceruntime.ResolveResult, evidence domaininference.PolicyDecision) (domaininference.PolicyDecision, error) {
		if evidence.Action == domaininference.PolicyDecisionAllowed && !sameInferenceRoute(current, previous) {
			// Persist the actual rejection, not an allow that we would have to
			// change in memory after its ID was written to the audit store.
			evidence.Action = domaininference.PolicyDecisionDenied
			evidence.Reason = inferenceRouteChangedReason
		}
		if sameAllowedDecisionEvidence(previous.Decision, evidence) {
			// The skipped write would have checked the quiesce gate. Don't
			// let reuse start provider work that the original path rejected.
			release, err := m.gate.Enter(ctx)
			if err != nil {
				return domaininference.PolicyDecision{}, quiesce.GRPCError(err)
			}
			defer release()
			return previous.Decision, nil
		}
		return store.UpsertPolicyDecision(ctx, evidence)
	}
}

func sameAllowedDecisionEvidence(persisted, current domaininference.PolicyDecision) bool {
	if persisted.ID == uuid.Nil || persisted.Action != domaininference.PolicyDecisionAllowed || current.Action != domaininference.PolicyDecisionAllowed ||
		current.GlobalAuthorizationRevision == 0 || current.SpaceAuthorizationRevision == 0 {
		return false
	}
	// Compare the entire audit payload (including policy matches and both
	// revision components). Only the store-assigned ID and time are ignored.
	persisted.ID, current.ID = uuid.Nil, uuid.Nil
	persisted.DecidedAt, current.DecidedAt = time.Time{}, time.Time{}
	return reflect.DeepEqual(persisted, current)
}
