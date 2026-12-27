package service

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/clustering/consensus"
	model "github.com/myceldb/mycel/internal/inference/model"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const recordTypeInferenceGlobalAuthorizationAssert wal.RecordType = "inference.global.authorization-assert.v1"

type globalAuthorizationAssertion struct {
	ExpectedRevision uint64 `json:"expected_revision"`
}

type globalAuthorizationFenceError struct {
	reason string
	code   codes.Code
	cause  error
}

func (e globalAuthorizationFenceError) Error() string {
	return "global inference authorization fence failed: " + e.reason
}

func (e globalAuthorizationFenceError) Unwrap() error {
	return e.cause
}

func (e globalAuthorizationFenceError) GRPCStatus() *status.Status {
	return status.New(e.code, e.Error())
}

func (e globalAuthorizationFenceError) AuthorizationFenceFailureReason() string {
	return e.reason
}

func newGlobalAuthorizationFenceError(reason string, cause error) error {
	code := status.Code(cause)
	if code == codes.OK {
		code = codes.Unavailable
	}
	return globalAuthorizationFenceError{reason: reason, code: code, cause: cause}
}

type inferenceSystemSnapshot struct {
	Version              uint32                `json:"version"`
	BudgetScopeHighWater uint64                `json:"budget_scope_high_water"`
	BudgetScopes         []model.BudgetScope   `json:"budget_scopes"`
	UsageEvents          []model.UsageEvent    `json:"usage_events"`
	ControlPlane         inferenceControlState `json:"control_plane"`
}

// AuthorizationRaftStateMachine validates global Intelligence Access state and
// applies replicated inference budget/usage records in the system Raft order.
type AuthorizationRaftStateMachine struct {
	Module *Module
}

func (AuthorizationRaftStateMachine) RaftStateMachineName() string { return "inference.authorization" }

func (AuthorizationRaftStateMachine) SupportsRaftCommandRecord(scope consensus.CommandScope, recordType wal.RecordType) bool {
	return scope == consensus.CommandScopeSystem && (recordType == recordTypeInferenceGlobalAuthorizationAssert || recordType == recordTypeInferenceBudget || recordType == recordTypeInferenceUsage || recordType == recordTypeInferenceControlPlane)
}

func (s AuthorizationRaftStateMachine) ApplyCommand(ctx context.Context, _ consensus.ApplyContext, cmd consensus.RaftCommand) error {
	if s.Module == nil {
		return consensus.NewFatalApplyError(fmt.Errorf("inference authorization state machine is not configured"))
	}
	switch cmd.RecordType {
	case recordTypeInferenceControlPlane:
		record := wal.Record{Type: cmd.RecordType, SchemaVersion: cmd.SchemaVersion, Encoding: cmd.Encoding, Payload: cmd.Payload}
		err := s.Module.applyInferenceControlRecord(ctx, record)
		if err == nil {
			return nil
		}
		switch status.Code(err) {
		case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition:
			return consensus.NewCommandRejection(err)
		default:
			return consensus.NewFatalApplyError(err)
		}
	case recordTypeInferenceBudget, recordTypeInferenceUsage:
		s.Module.budgetApplyMu.Lock()
		defer s.Module.budgetApplyMu.Unlock()
		record := wal.Record{Type: cmd.RecordType, SchemaVersion: cmd.SchemaVersion, Encoding: cmd.Encoding, Payload: cmd.Payload}
		var err error
		if cmd.RecordType == recordTypeInferenceBudget {
			err = s.Module.applyInferenceBudget(ctx, record)
		} else {
			err = s.Module.applyInferenceUsage(ctx, record)
		}
		if err == nil {
			return nil
		}
		if status.Code(err) == codes.FailedPrecondition {
			return consensus.NewCommandRejection(err)
		}
		return consensus.NewFatalApplyError(err)
	case recordTypeInferenceGlobalAuthorizationAssert:
		var assertion globalAuthorizationAssertion
		if err := json.Unmarshal(cmd.Payload, &assertion); err != nil {
			return fmt.Errorf("decode global authorization assertion: %w", err)
		}
		if assertion.ExpectedRevision == 0 {
			return fmt.Errorf("global authorization assertion revision is required")
		}
		source := s.Module.authorizationRevisionSource()
		if source == nil {
			return fmt.Errorf("authoritative global authorization revision source is not configured")
		}
		current, err := source.GlobalAuthorizationRevision(ctx)
		if err != nil {
			return err
		}
		if current != assertion.ExpectedRevision {
			return consensus.NewCommandRejection(status.Error(codes.FailedPrecondition, "global inference authorization revision changed"))
		}
		return nil
	default:
		return fmt.Errorf("unsupported inference system record type %q", cmd.RecordType)
	}
}

func (s AuthorizationRaftStateMachine) Snapshot() ([]byte, error) {
	if s.Module == nil {
		return nil, fmt.Errorf("inference system state machine is not configured")
	}
	s.Module.budgetApplyMu.Lock()
	defer s.Module.budgetApplyMu.Unlock()
	s.Module.controlApplyMu.Lock()
	defer s.Module.controlApplyMu.Unlock()
	s.Module.mu.Lock()
	ledger := s.Module.usageBase
	s.Module.mu.Unlock()
	if ledger == nil {
		return nil, fmt.Errorf("inference budget ledger is not configured")
	}
	ctx := context.Background()
	scopes, err := ledger.ListBudgetScopes(ctx)
	if err != nil {
		return nil, err
	}
	highWater, err := ledger.BudgetScopeHighWater(ctx)
	if err != nil {
		return nil, err
	}
	usageEvents, err := ledger.ListUsageEvents(ctx)
	if err != nil {
		return nil, err
	}
	s.Module.controlMu.RLock()
	control, err := cloneInferenceControlState(s.Module.controlState)
	s.Module.controlMu.RUnlock()
	if err != nil {
		return nil, err
	}
	return json.Marshal(inferenceSystemSnapshot{Version: 2, BudgetScopeHighWater: highWater, BudgetScopes: scopes, UsageEvents: usageEvents, ControlPlane: control})
}

func (s AuthorizationRaftStateMachine) RestoreSnapshot(data []byte) error {
	if s.Module == nil {
		return fmt.Errorf("inference system state machine is not configured")
	}
	if len(data) == 0 {
		return nil
	}
	s.Module.budgetApplyMu.Lock()
	defer s.Module.budgetApplyMu.Unlock()
	s.Module.controlApplyMu.Lock()
	defer s.Module.controlApplyMu.Unlock()
	var snapshot inferenceSystemSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return fmt.Errorf("decode inference system snapshot: %w", err)
	}
	if snapshot.Version != 1 && snapshot.Version != 2 {
		return fmt.Errorf("unsupported inference system snapshot version %d", snapshot.Version)
	}
	if snapshot.Version == 1 {
		snapshot.ControlPlane = newInferenceControlState()
	} else {
		normalizeInferenceControlState(&snapshot.ControlPlane)
		if err := validateInferenceControlState(snapshot.ControlPlane); err != nil {
			return fmt.Errorf("validate inference control-plane snapshot: %w", err)
		}
	}
	s.Module.mu.Lock()
	ledger := s.Module.usageBase
	s.Module.mu.Unlock()
	if ledger == nil {
		return fmt.Errorf("inference budget ledger is not configured")
	}
	ctx := context.Background()
	if err := s.Module.persistInferenceControlState(ctx, snapshot.ControlPlane); err != nil {
		return err
	}
	if err := ledger.ReplaceInferenceSnapshot(ctx, snapshot.BudgetScopes, snapshot.BudgetScopeHighWater, snapshot.UsageEvents); err != nil {
		return err
	}
	s.Module.controlMu.Lock()
	s.Module.controlState = snapshot.ControlPlane
	s.Module.controlMu.Unlock()
	return nil
}

func (m *Module) EnableExperimentalAuthorizationRaft(groups *consensus.MultiGroup) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raftGroups = groups
}

func (m *Module) EnsureLinearizableBudgetRead(ctx context.Context) error {
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups == nil {
		return nil
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 {
		return status.Error(codes.Unavailable, "inference budget system group is unavailable")
	}
	if _, err := group.LinearizableRead(ctx); err != nil {
		return status.Error(codes.Unavailable, "inference budget linearizable read is unavailable")
	}
	return nil
}

func (m *Module) proposeInferenceSystemMutation(ctx context.Context, recordType wal.RecordType, rec inferenceMutationRecord) (bool, error) {
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups == nil {
		return false, nil
	}
	payload, err := json.Marshal(rec)
	if err != nil {
		return true, err
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil || group.Leader() == 0 {
		return true, status.Error(codes.Unavailable, "inference budget system group is unavailable")
	}
	commandPrefix := "inference-usage-"
	if recordType == recordTypeInferenceBudget {
		commandPrefix = "inference-budget-"
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordType, payload, commandPrefix+uuid.NewString())
	if _, err := group.Propose(ctx, cmd); err != nil {
		return true, err
	}
	return true, nil
}

func (m *Module) currentGlobalAuthorizationRevision(ctx context.Context) (uint64, error) {
	if source := m.authorizationRevisionSource(); source != nil {
		return source.GlobalAuthorizationRevision(ctx)
	}
	return globalAuthorizationStateRevision(ctx, m.GlobalManager())
}

func (m *Module) AssertGlobalAuthorizationRevision(ctx context.Context, expected uint64) error {
	if expected == 0 {
		return status.Error(codes.FailedPrecondition, "global inference authorization revision is required")
	}
	m.mu.Lock()
	groups := m.raftGroups
	m.mu.Unlock()
	if groups == nil {
		current, err := m.currentGlobalAuthorizationRevision(ctx)
		if err != nil {
			return err
		}
		if current != expected {
			return status.Error(codes.FailedPrecondition, "global inference authorization revision changed")
		}
		return nil
	}
	payload, err := json.Marshal(globalAuthorizationAssertion{ExpectedRevision: expected})
	if err != nil {
		return err
	}
	group, ok := groups.Group(consensus.SystemGroupID)
	if !ok || group == nil {
		return newGlobalAuthorizationFenceError("system_group_missing", status.Error(codes.Unavailable, "inference authorization system group is missing"))
	}
	if group.Leader() == 0 {
		return newGlobalAuthorizationFenceError("system_group_no_leader", status.Error(codes.Unavailable, "inference authorization system group has no leader"))
	}
	cmd := consensus.NewCommand(consensus.CommandScopeSystem, recordTypeInferenceGlobalAuthorizationAssert, payload, "inference-auth-assert-"+uuid.NewString())
	if _, err := group.Propose(ctx, cmd); err != nil {
		if status.Code(err) == codes.FailedPrecondition {
			return err
		}
		switch {
		case group.ApplyFailure() != nil:
			return newGlobalAuthorizationFenceError("system_group_apply_failed", err)
		case group.Leader() == 0:
			return newGlobalAuthorizationFenceError("system_group_leader_lost", err)
		default:
			return newGlobalAuthorizationFenceError("system_group_proposal_failed", err)
		}
	}
	return nil
}
