package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	ReasonInvalidArgument             = "INVALID_ARGUMENT"
	ReasonStoragePlanStale            = "STORAGE_PLAN_STALE"
	ReasonStorageConfirmationRequired = "STORAGE_CONFIRMATION_REQUIRED"
	ReasonStorageBackupRequired       = "STORAGE_BACKUP_REQUIRED"
	ReasonStorageQuiescenceRequired   = "STORAGE_QUIESCENCE_REQUIRED"
	ReasonStorageActionUnsupported    = "STORAGE_ACTION_UNSUPPORTED"
	ReasonOperationNotFound           = "OPERATION_NOT_FOUND"
	ReasonOperationNotCancellable     = "OPERATION_NOT_CANCELLABLE"
	ReasonIdempotencyConflict         = "IDEMPOTENCY_CONFLICT"
)

type ServiceError struct {
	Reason                  string
	PlanID                  string
	ExpectedInventoryDigest [32]byte
	ObservedInventoryDigest [32]byte
	ExpectedPlanDigest      [32]byte
	Action                  Action
	Requirements            Requirements
	Message                 string
}

func (e *ServiceError) Error() string {
	if e == nil || strings.TrimSpace(e.Message) == "" {
		return "retrieval storage operation failed"
	}
	return e.Message
}

type Executor interface {
	Supports(Action) bool
	Execute(context.Context, Execution) error
}

type Execution struct {
	OperationID         string
	PlanID              string
	PlanDigest          [32]byte
	InventoryDigest     [32]byte
	Scope               Scope
	Action              Action
	SelectedItemIDs     []string
	SelectedItems       []InventoryItem
	BaseRevision        uint64
	VerifiedBackupSetID string
}

type BackupVerification struct {
	BackupSetID     string
	PlanID          string
	PlanDigest      [32]byte
	InventoryDigest [32]byte
	Scope           Scope
	Action          Action
	BaseRevision    uint64
	SelectedItemIDs []string
}

type BackupVerifier interface {
	VerifyBackup(context.Context, BackupVerification) error
}

type QuiescenceRequirement struct {
	PlanID          string
	PlanDigest      [32]byte
	InventoryDigest [32]byte
	Scope           Scope
	Action          Action
	BaseRevision    uint64
	SelectedItemIDs []string
}

type QuiescenceLease interface {
	Release(context.Context) error
}

type QuiescenceVerifier interface {
	AcquireDomainQuiescence(context.Context, QuiescenceRequirement) (QuiescenceLease, error)
}

type ServiceOptions struct {
	Inspector         Inspector
	Executor          Executor
	BackupVerifier    BackupVerifier
	Quiescence        QuiescenceVerifier
	PlanTTL           time.Duration
	Now               func() time.Time
	DevelopmentMode   bool
	TerminalRetention int
	StateStore        StateStore
}

type ApplyInput struct {
	PrincipalID                             string
	Scope                                   Scope
	PlanID                                  string
	PlanDigest                              [32]byte
	ConfirmationToken                       []byte
	VerifiedBackupSetID                     string
	AcknowledgeExternalDataCannotRegenerate bool
	IdempotencyKey                          string
}

type idempotencyRecord struct {
	Digest      [32]byte
	OperationID string
}

type operationRecord struct {
	operation Operation
	cancel    context.CancelFunc
}

type Service struct {
	inspector       Inspector
	executor        Executor
	backup          BackupVerifier
	quiescence      QuiescenceVerifier
	planTTL         time.Duration
	now             func() time.Time
	developmentMode bool
	retention       int
	stateStore      StateStore

	mu          sync.Mutex
	plans       map[string]Plan
	operations  map[string]*operationRecord
	idempotency map[string]idempotencyRecord
	updates     chan struct{}
}

func NewService(options ServiceOptions) (*Service, error) {
	if options.Inspector == nil {
		return nil, errors.New("retrieval storage service inspector is required")
	}
	if options.PlanTTL <= 0 {
		options.PlanTTL = 10 * time.Minute
	}
	if options.Now == nil {
		options.Now = time.Now
	}
	if options.TerminalRetention <= 0 {
		options.TerminalRetention = 256
	}
	service := &Service{inspector: options.Inspector, executor: options.Executor, backup: options.BackupVerifier, quiescence: options.Quiescence, planTTL: options.PlanTTL, now: options.Now, developmentMode: options.DevelopmentMode, retention: options.TerminalRetention, stateStore: options.StateStore, plans: map[string]Plan{}, operations: map[string]*operationRecord{}, idempotency: map[string]idempotencyRecord{}, updates: make(chan struct{})}
	if options.StateStore != nil {
		snapshot, err := options.StateStore.Load()
		if err != nil {
			return nil, err
		}
		now := options.Now().UTC()
		recovered := false
		for _, operation := range snapshot.Operations {
			if strings.TrimSpace(operation.OperationID) == "" {
				return nil, fmt.Errorf("%w: operation identity is missing", ErrState)
			}
			if operation.State == OperationStatePending || operation.State == OperationStateRunning {
				operation.State = OperationStateFailed
				operation.Stage = "interrupted"
				operation.Cancellable = false
				operation.TerminalReason = "DAEMON_RESTARTED"
				operation.TerminalMessage = "retrieval storage operation was interrupted by daemon restart"
				operation.UpdateTime = now
				operation.EventSequence++
				recovered = true
			}
			service.operations[operation.OperationID] = &operationRecord{operation: cloneOperation(operation)}
		}
		for key, record := range snapshot.Idempotency {
			if service.operations[record.OperationID] != nil {
				service.idempotency[key] = idempotencyRecord{Digest: record.Digest, OperationID: record.OperationID}
			}
		}
		service.pruneLocked(now)
		if recovered {
			if err := service.saveLocked(); err != nil {
				return nil, err
			}
		}
	}
	return service, nil
}

func (s *Service) Inspect(ctx context.Context, scope Scope) (Inspection, error) {
	return s.inspector.Inspect(ctx, scope)
}

func (s *Service) Plan(ctx context.Context, scope Scope, action Action, inventory [32]byte, selected []string) (Plan, error) {
	if action < ActionValidate || action > ActionResetAuthoritativeEmbeddings || inventory == ([32]byte{}) {
		return Plan{}, &ServiceError{Reason: ReasonInvalidArgument, Action: action, Message: "action and inventory digest are required"}
	}
	inspection, err := s.inspector.Inspect(ctx, scope)
	if err != nil {
		return Plan{}, err
	}
	if inspection.InventoryDigest != inventory {
		return Plan{}, &ServiceError{Reason: ReasonStoragePlanStale, ObservedInventoryDigest: inspection.InventoryDigest, ExpectedInventoryDigest: inventory, Action: action, Message: "retrieval storage inventory changed before planning"}
	}
	selectedItems, err := selectItems(inspection.Items, action, selected)
	if err != nil {
		return Plan{}, err
	}
	now := s.now().UTC()
	plan := Plan{PlanID: uuid.NewString(), Scope: scope, Action: action, BaseRevision: inspection.Revision, InventoryDigest: inventory, SelectedItemIDs: itemIDs(selectedItems), ExpireTime: now.Add(s.planTTL)}
	plan.Requirements, plan.Consequences = actionRequirements(action, selectedItems, s.developmentMode)
	plan.Applicable = action == ActionValidate || (len(selectedItems) > 0 && s.executor != nil && s.executor.Supports(action))
	if action != ActionValidate && len(selectedItems) == 0 {
		plan.Diagnostics = append(plan.Diagnostics, Diagnostic{Code: "STORAGE_ACTION_HAS_NO_MATCHING_ITEMS", Severity: DiagnosticSeverityError, Field: "selected_item_ids", Message: "no inventory items match the requested action"})
	} else if action != ActionValidate && (s.executor == nil || !s.executor.Supports(action)) {
		plan.Diagnostics = append(plan.Diagnostics, Diagnostic{Code: ReasonStorageActionUnsupported, Severity: DiagnosticSeverityError, Field: "action", Message: "this daemon cannot safely apply the requested storage action"})
	}
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		return Plan{}, fmt.Errorf("generate retrieval storage confirmation token: %w", err)
	}
	plan.confirmationSHA256 = sha256.Sum256(token)
	plan.ConfirmationToken = token
	plan.PlanDigest, err = digestPlan(plan)
	if err != nil {
		return Plan{}, fmt.Errorf("digest retrieval storage plan: %w", err)
	}
	stored := clonePlan(plan)
	stored.ConfirmationToken = nil
	s.mu.Lock()
	s.pruneLocked(now)
	s.plans[plan.PlanID] = stored
	s.mu.Unlock()
	return clonePlan(plan), nil
}

func (s *Service) Apply(ctx context.Context, input ApplyInput) (Operation, error) {
	if strings.TrimSpace(input.PrincipalID) == "" || strings.TrimSpace(input.PlanID) == "" || strings.TrimSpace(input.IdempotencyKey) == "" || len(input.ConfirmationToken) == 0 {
		return Operation{}, &ServiceError{Reason: ReasonInvalidArgument, Message: "principal, plan, confirmation token and idempotency key are required"}
	}
	requestDigest := digestApply(input)
	idempotencyMaterial := strings.Join([]string{input.PrincipalID, input.Scope.SpaceID, input.Scope.DomainID, input.IdempotencyKey}, "\x00")
	idempotencyDigest := sha256.Sum256([]byte(idempotencyMaterial))
	idempotencyKey := fmt.Sprintf("%x", idempotencyDigest[:])

	now := s.now().UTC()
	s.mu.Lock()
	s.pruneLocked(now)
	if previous, ok := s.idempotency[idempotencyKey]; ok {
		if previous.Digest != requestDigest {
			s.mu.Unlock()
			return Operation{}, &ServiceError{Reason: ReasonIdempotencyConflict, Message: "idempotency key was already used for a different storage action"}
		}
		if record := s.operations[previous.OperationID]; record != nil {
			operation := cloneOperation(record.operation)
			s.mu.Unlock()
			return operation, nil
		}
		delete(s.idempotency, idempotencyKey)
	}
	plan, ok := s.plans[input.PlanID]
	s.mu.Unlock()
	if !ok || now.After(plan.ExpireTime) {
		return Operation{}, &ServiceError{Reason: ReasonStoragePlanStale, PlanID: input.PlanID, ExpectedPlanDigest: input.PlanDigest, Message: "retrieval storage plan is missing or expired"}
	}
	if plan.Scope != input.Scope || plan.PlanDigest != input.PlanDigest {
		return Operation{}, &ServiceError{Reason: ReasonStoragePlanStale, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage plan does not match the apply request"}
	}
	if sha256.Sum256(input.ConfirmationToken) != plan.confirmationSHA256 {
		return Operation{}, &ServiceError{Reason: ReasonStorageConfirmationRequired, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage confirmation token is invalid"}
	}
	if !plan.Applicable {
		return Operation{}, &ServiceError{Reason: ReasonStorageActionUnsupported, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage plan is not safely applicable"}
	}
	inspection, err := s.inspector.Inspect(ctx, input.Scope)
	if err != nil {
		return Operation{}, err
	}
	if inspection.InventoryDigest != plan.InventoryDigest || inspection.Revision != plan.BaseRevision {
		return Operation{}, &ServiceError{Reason: ReasonStoragePlanStale, PlanID: plan.PlanID, ExpectedInventoryDigest: plan.InventoryDigest, ObservedInventoryDigest: inspection.InventoryDigest, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage inventory changed before apply"}
	}
	selectedItems, err := inventoryItemsByID(inspection.Items, plan.SelectedItemIDs)
	if err != nil {
		return Operation{}, &ServiceError{Reason: ReasonStoragePlanStale, PlanID: plan.PlanID, ExpectedInventoryDigest: plan.InventoryDigest, ObservedInventoryDigest: inspection.InventoryDigest, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage plan items changed before apply"}
	}
	if plan.Requirements.ExternalDataAcknowledgment && !input.AcknowledgeExternalDataCannotRegenerate {
		return Operation{}, &ServiceError{Reason: ReasonStorageConfirmationRequired, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "external data regeneration consequence was not acknowledged"}
	}
	verification := planVerification(plan)
	if plan.Requirements.VerifiedBackup {
		verification.BackupSetID = strings.TrimSpace(input.VerifiedBackupSetID)
		if verification.BackupSetID == "" || s.backup == nil || s.backup.VerifyBackup(ctx, verification) != nil {
			return Operation{}, &ServiceError{Reason: ReasonStorageBackupRequired, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "a verified backup bound to this plan and target is required before applying this storage action"}
		}
	}
	var quiescenceLease QuiescenceLease
	releaseQuiescence := func(operationErr error) error {
		if quiescenceLease == nil {
			return operationErr
		}
		releaseErr := quiescenceLease.Release(context.Background())
		quiescenceLease = nil
		return errors.Join(operationErr, releaseErr)
	}
	if plan.Requirements.DomainQuiescence {
		if s.quiescence == nil {
			return Operation{}, &ServiceError{Reason: ReasonStorageQuiescenceRequired, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "domain quiescence is required before applying this storage action"}
		}
		quiescenceLease, err = s.quiescence.AcquireDomainQuiescence(ctx, QuiescenceRequirement{PlanID: verification.PlanID, PlanDigest: verification.PlanDigest, InventoryDigest: verification.InventoryDigest, Scope: verification.Scope, Action: verification.Action, BaseRevision: verification.BaseRevision, SelectedItemIDs: append([]string(nil), verification.SelectedItemIDs...)})
		if err != nil || quiescenceLease == nil {
			if quiescenceLease != nil {
				_ = quiescenceLease.Release(context.Background())
				quiescenceLease = nil
			}
			return Operation{}, &ServiceError{Reason: ReasonStorageQuiescenceRequired, PlanID: plan.PlanID, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "domain quiescence is required before applying this storage action"}
		}
	}
	inspection, err = s.inspector.Inspect(ctx, input.Scope)
	if err != nil {
		return Operation{}, releaseQuiescence(err)
	}
	if inspection.InventoryDigest != plan.InventoryDigest || inspection.Revision != plan.BaseRevision {
		return Operation{}, releaseQuiescence(&ServiceError{Reason: ReasonStoragePlanStale, PlanID: plan.PlanID, ExpectedInventoryDigest: plan.InventoryDigest, ObservedInventoryDigest: inspection.InventoryDigest, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage inventory changed while applying safety gates"})
	}
	selectedItems, err = inventoryItemsByID(inspection.Items, plan.SelectedItemIDs)
	if err != nil {
		return Operation{}, releaseQuiescence(&ServiceError{Reason: ReasonStoragePlanStale, PlanID: plan.PlanID, ExpectedInventoryDigest: plan.InventoryDigest, ObservedInventoryDigest: inspection.InventoryDigest, ExpectedPlanDigest: plan.PlanDigest, Action: plan.Action, Requirements: plan.Requirements, Message: "retrieval storage plan items changed while applying safety gates"})
	}

	operationID := uuid.NewString()
	state := OperationStateRunning
	cancellable := plan.Action != ActionValidate
	operation := Operation{OperationID: operationID, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, InventoryDigest: plan.InventoryDigest, VerifiedBackupSetID: verification.BackupSetID, Action: plan.Action, Scope: plan.Scope, SelectedItemIDs: append([]string(nil), plan.SelectedItemIDs...), State: state, TotalUnits: uint64(max(1, len(plan.SelectedItemIDs))), Stage: "applying", Cancellable: cancellable, LogicalRevision: plan.BaseRevision, EventSequence: 1, CreateTime: now, UpdateTime: now}
	if plan.Action == ActionValidate {
		operation.State = OperationStateSucceeded
		operation.CompletedUnits = operation.TotalUnits
		operation.Stage = "validated"
		operation.Cancellable = false
		operation.EventSequence = 2
	}

	s.mu.Lock()
	// Recheck under the lock so concurrent retries cannot create duplicate work.
	if previous, ok := s.idempotency[idempotencyKey]; ok {
		if previous.Digest != requestDigest {
			s.mu.Unlock()
			return Operation{}, &ServiceError{Reason: ReasonIdempotencyConflict, Message: "idempotency key was already used for a different storage action"}
		}
		out := cloneOperation(s.operations[previous.OperationID].operation)
		s.mu.Unlock()
		return out, releaseQuiescence(nil)
	}
	record := &operationRecord{operation: operation}
	s.operations[operationID] = record
	s.idempotency[idempotencyKey] = idempotencyRecord{Digest: requestDigest, OperationID: operationID}
	delete(s.plans, plan.PlanID)
	if err := s.saveLocked(); err != nil {
		delete(s.operations, operationID)
		delete(s.idempotency, idempotencyKey)
		s.plans[plan.PlanID] = plan
		s.mu.Unlock()
		return Operation{}, releaseQuiescence(err)
	}
	s.signalLocked()
	s.mu.Unlock()

	if plan.Action != ActionValidate {
		runCtx, cancel := context.WithCancel(context.Background())
		s.mu.Lock()
		record.cancel = cancel
		s.mu.Unlock()
		go s.execute(runCtx, operationID, Execution{OperationID: operationID, PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, InventoryDigest: plan.InventoryDigest, Scope: plan.Scope, Action: plan.Action, SelectedItemIDs: append([]string(nil), plan.SelectedItemIDs...), SelectedItems: cloneInventoryItems(selectedItems), BaseRevision: plan.BaseRevision, VerifiedBackupSetID: verification.BackupSetID}, quiescenceLease)
		quiescenceLease = nil
	}
	return cloneOperation(operation), nil
}

func (s *Service) execute(ctx context.Context, operationID string, input Execution, lease QuiescenceLease) {
	err := s.executor.Execute(ctx, input)
	if lease != nil {
		err = errors.Join(err, lease.Release(context.Background()))
	}
	now := s.now().UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	record := s.operations[operationID]
	if record == nil || record.operation.State == OperationStateCancelled {
		return
	}
	record.cancel = nil
	record.operation.Cancellable = false
	record.operation.UpdateTime = now
	record.operation.EventSequence++
	if err != nil {
		record.operation.State = OperationStateFailed
		record.operation.Stage = "failed"
		record.operation.TerminalReason = "STORAGE_ACTION_FAILED"
		record.operation.TerminalMessage = "retrieval storage action failed"
	} else {
		record.operation.State = OperationStateSucceeded
		record.operation.CompletedUnits = record.operation.TotalUnits
		record.operation.Stage = "completed"
	}
	_ = s.saveLocked()
	s.signalLocked()
}

func (s *Service) Get(scope Scope, operationID string) (Operation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record := s.operations[strings.TrimSpace(operationID)]
	if record == nil || record.operation.Scope != scope {
		return Operation{}, &ServiceError{Reason: ReasonOperationNotFound, Message: "retrieval storage operation was not found"}
	}
	return cloneOperation(record.operation), nil
}

func (s *Service) List(scope Scope, actions []Action, states []OperationState) []Operation {
	actionSet := make(map[Action]struct{}, len(actions))
	for _, action := range actions {
		actionSet[action] = struct{}{}
	}
	stateSet := make(map[OperationState]struct{}, len(states))
	for _, state := range states {
		stateSet[state] = struct{}{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Operation, 0, len(s.operations))
	for _, record := range s.operations {
		operation := record.operation
		if operation.Scope != scope {
			continue
		}
		if len(actionSet) > 0 {
			if _, ok := actionSet[operation.Action]; !ok {
				continue
			}
		}
		if len(stateSet) > 0 {
			if _, ok := stateSet[operation.State]; !ok {
				continue
			}
		}
		out = append(out, cloneOperation(operation))
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].CreateTime.Equal(out[b].CreateTime) {
			return out[a].OperationID < out[b].OperationID
		}
		return out[a].CreateTime.Before(out[b].CreateTime)
	})
	return out
}

func (s *Service) Cancel(scope Scope, operationID string) (Operation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record := s.operations[strings.TrimSpace(operationID)]
	if record == nil || record.operation.Scope != scope {
		return Operation{}, &ServiceError{Reason: ReasonOperationNotFound, Message: "retrieval storage operation was not found"}
	}
	if !record.operation.Cancellable || record.cancel == nil || (record.operation.State != OperationStatePending && record.operation.State != OperationStateRunning) {
		return Operation{}, &ServiceError{Reason: ReasonOperationNotCancellable, Message: "retrieval storage operation is not cancellable"}
	}
	record.cancel()
	record.cancel = nil
	record.operation.State = OperationStateCancelled
	record.operation.Stage = "cancelled"
	record.operation.Cancellable = false
	record.operation.UpdateTime = s.now().UTC()
	record.operation.EventSequence++
	if err := s.saveLocked(); err != nil {
		return Operation{}, err
	}
	s.signalLocked()
	return cloneOperation(record.operation), nil
}

func (s *Service) WaitForSequence(ctx context.Context, scope Scope, operationID string, after uint64) (Operation, error) {
	for {
		s.mu.Lock()
		record := s.operations[strings.TrimSpace(operationID)]
		if record == nil || record.operation.Scope != scope {
			s.mu.Unlock()
			return Operation{}, &ServiceError{Reason: ReasonOperationNotFound, Message: "retrieval storage operation was not found"}
		}
		if record.operation.EventSequence > after || isTerminal(record.operation.State) {
			out := cloneOperation(record.operation)
			s.mu.Unlock()
			return out, nil
		}
		updates := s.updates
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return Operation{}, ctx.Err()
		case <-updates:
		}
	}
}

func selectItems(items []InventoryItem, action Action, requested []string) ([]InventoryItem, error) {
	byID := make(map[string]InventoryItem, len(items))
	for _, item := range items {
		byID[item.ItemID] = item
	}
	candidate := make([]InventoryItem, 0, len(items))
	if len(requested) == 0 {
		candidate = append(candidate, items...)
	} else {
		seen := map[string]struct{}{}
		for _, id := range requested {
			id = strings.TrimSpace(id)
			if _, duplicate := seen[id]; duplicate {
				continue
			}
			item, ok := byID[id]
			if !ok {
				return nil, &ServiceError{Reason: ReasonInvalidArgument, Action: action, Message: "selected storage item is not in the inspected inventory"}
			}
			seen[id] = struct{}{}
			candidate = append(candidate, item)
		}
	}
	out := candidate[:0]
	for _, item := range candidate {
		matches := action == ActionValidate || (action == ActionRebuildDerived && item.Classification == ClassificationRebuildableDerived) || (action == ActionArchiveAmbiguousLegacy && item.Classification == ClassificationAmbiguousLegacy) || (action == ActionResetAuthoritativeEmbeddings && item.Classification == ClassificationAuthoritative && (item.Kind == ItemKindEmbeddingSet || item.Kind == ItemKindAuthoritativeVectorSegment))
		if matches {
			out = append(out, item)
		} else if len(requested) > 0 {
			return nil, &ServiceError{Reason: ReasonInvalidArgument, Action: action, Message: "selected storage item is incompatible with the requested action"}
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ItemID < out[b].ItemID })
	return out, nil
}

func planVerification(plan Plan) BackupVerification {
	return BackupVerification{PlanID: plan.PlanID, PlanDigest: plan.PlanDigest, InventoryDigest: plan.InventoryDigest, Scope: plan.Scope, Action: plan.Action, BaseRevision: plan.BaseRevision, SelectedItemIDs: append([]string(nil), plan.SelectedItemIDs...)}
}

func actionRequirements(action Action, items []InventoryItem, development bool) (Requirements, []Consequence) {
	requirements := Requirements{}
	var consequences []Consequence
	switch action {
	case ActionRebuildDerived:
		consequences = []Consequence{ConsequenceReadinessBlockedDuringAction, ConsequenceDerivedRebuildRequired}
	case ActionArchiveAmbiguousLegacy:
		requirements.DomainQuiescence = true
		consequences = []Consequence{ConsequenceReadinessBlockedDuringAction, ConsequenceLegacyArchiveCreated}
	case ActionResetAuthoritativeEmbeddings:
		requirements.DomainQuiescence = true
		requirements.VerifiedBackup = !development
		consequences = []Consequence{ConsequenceReadinessBlockedDuringAction, ConsequenceAuthoritativeEmbeddingsRemoved, ConsequenceBackupRestoreRequiredForRollback}
		for _, item := range items {
			if item.ExternallyGenerated {
				requirements.ExternalDataAcknowledgment = true
				consequences = append(consequences, ConsequenceExternalDataMayNotRegenerate)
				break
			}
		}
	}
	return requirements, consequences
}

func itemIDs(items []InventoryItem) []string {
	out := make([]string, len(items))
	for index, item := range items {
		out[index] = item.ItemID
	}
	return out
}

func inventoryItemsByID(items []InventoryItem, selected []string) ([]InventoryItem, error) {
	byID := make(map[string]InventoryItem, len(items))
	for _, item := range items {
		byID[item.ItemID] = item
	}
	out := make([]InventoryItem, 0, len(selected))
	for _, itemID := range selected {
		item, ok := byID[itemID]
		if !ok {
			return nil, ErrInspect
		}
		out = append(out, item)
	}
	return out, nil
}

func digestPlan(plan Plan) ([32]byte, error) {
	value := struct {
		Version         uint32        `json:"version"`
		PlanID          string        `json:"plan_id"`
		Scope           Scope         `json:"scope"`
		Action          Action        `json:"action"`
		BaseRevision    uint64        `json:"base_revision"`
		InventoryDigest [32]byte      `json:"inventory_digest"`
		SelectedItemIDs []string      `json:"selected_item_ids"`
		Consequences    []Consequence `json:"consequences"`
		Requirements    Requirements  `json:"requirements"`
		Applicable      bool          `json:"applicable"`
		ExpireTime      time.Time     `json:"expire_time"`
	}{Version: 1, PlanID: plan.PlanID, Scope: plan.Scope, Action: plan.Action, BaseRevision: plan.BaseRevision, InventoryDigest: plan.InventoryDigest, SelectedItemIDs: plan.SelectedItemIDs, Consequences: plan.Consequences, Requirements: plan.Requirements, Applicable: plan.Applicable, ExpireTime: plan.ExpireTime}
	raw, err := json.Marshal(value)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

func digestApply(input ApplyInput) [32]byte {
	confirmation := sha256.Sum256(input.ConfirmationToken)
	raw, _ := json.Marshal(struct {
		Scope        Scope    `json:"scope"`
		PlanID       string   `json:"plan_id"`
		PlanDigest   [32]byte `json:"plan_digest"`
		Confirmation [32]byte `json:"confirmation"`
		BackupID     string   `json:"backup_id"`
		Acknowledge  bool     `json:"acknowledge"`
	}{Scope: input.Scope, PlanID: input.PlanID, PlanDigest: input.PlanDigest, Confirmation: confirmation, BackupID: input.VerifiedBackupSetID, Acknowledge: input.AcknowledgeExternalDataCannotRegenerate})
	return sha256.Sum256(raw)
}

func (s *Service) pruneLocked(now time.Time) {
	for id, plan := range s.plans {
		if now.After(plan.ExpireTime) {
			delete(s.plans, id)
		}
	}
	if len(s.operations) <= s.retention {
		return
	}
	terminal := make([]Operation, 0, len(s.operations))
	for _, record := range s.operations {
		if isTerminal(record.operation.State) {
			terminal = append(terminal, record.operation)
		}
	}
	sort.Slice(terminal, func(a, b int) bool { return terminal[a].UpdateTime.Before(terminal[b].UpdateTime) })
	for len(s.operations) > s.retention && len(terminal) > 0 {
		operationID := terminal[0].OperationID
		delete(s.operations, operationID)
		for key, record := range s.idempotency {
			if record.OperationID == operationID {
				delete(s.idempotency, key)
			}
		}
		terminal = terminal[1:]
	}
}

func (s *Service) saveLocked() error {
	if s.stateStore == nil {
		return nil
	}
	snapshot := StateSnapshot{Operations: make([]Operation, 0, len(s.operations)), Idempotency: make(map[string]StateIdempotencyRecord, len(s.idempotency))}
	for _, record := range s.operations {
		snapshot.Operations = append(snapshot.Operations, cloneOperation(record.operation))
	}
	for key, record := range s.idempotency {
		snapshot.Idempotency[key] = StateIdempotencyRecord{Digest: record.Digest, OperationID: record.OperationID}
	}
	return s.stateStore.Save(snapshot)
}

func (s *Service) signalLocked() {
	close(s.updates)
	s.updates = make(chan struct{})
}

func isTerminal(state OperationState) bool {
	return state == OperationStateSucceeded || state == OperationStateFailed || state == OperationStateCancelled
}

func clonePlan(plan Plan) Plan {
	plan.ConfirmationToken = append([]byte(nil), plan.ConfirmationToken...)
	plan.SelectedItemIDs = append([]string(nil), plan.SelectedItemIDs...)
	plan.Consequences = append([]Consequence(nil), plan.Consequences...)
	plan.Diagnostics = append([]Diagnostic(nil), plan.Diagnostics...)
	return plan
}

func cloneOperation(operation Operation) Operation {
	operation.SelectedItemIDs = append([]string(nil), operation.SelectedItemIDs...)
	return operation
}

func cloneInventoryItems(items []InventoryItem) []InventoryItem {
	out := append([]InventoryItem(nil), items...)
	for index := range out {
		out[index].Diagnostics = append([]Diagnostic(nil), out[index].Diagnostics...)
	}
	return out
}
