package service

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/myceldb/mycel/internal/clustering/consensus"
	"github.com/myceldb/mycel/internal/wal"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type RaftStateMachine struct {
	Module *Module
}

func (RaftStateMachine) RaftStateMachineName() string { return "embedding.catalog" }

func (RaftStateMachine) SupportsRaftCommandRecord(scope consensus.CommandScope, recordType wal.RecordType) bool {
	return scope == consensus.CommandScopeSystem && recordType == recordTypeEmbeddingCatalogV1
}

func (s RaftStateMachine) ApplyCommand(ctx context.Context, _ consensus.ApplyContext, cmd consensus.RaftCommand) error {
	if s.Module == nil {
		return consensus.NewFatalApplyError(fmt.Errorf("embedding catalog state machine is not configured"))
	}
	if cmd.RecordType != recordTypeEmbeddingCatalogV1 {
		return fmt.Errorf("unsupported embedding catalog record type %q", cmd.RecordType)
	}
	var mutation mutation
	if err := json.Unmarshal(cmd.Payload, &mutation); err != nil {
		return consensus.NewFatalApplyError(fmt.Errorf("decode embedding catalog mutation: %w", err))
	}
	if err := s.Module.applyMutation(ctx, mutation); err != nil {
		switch status.Code(err) {
		case codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.Aborted, codes.FailedPrecondition:
			return consensus.NewCommandRejection(err)
		default:
			return consensus.NewFatalApplyError(err)
		}
	}
	return nil
}

func (s RaftStateMachine) Snapshot() ([]byte, error) {
	if s.Module == nil {
		return nil, fmt.Errorf("embedding catalog state machine is not configured")
	}
	s.Module.applyMu.Lock()
	defer s.Module.applyMu.Unlock()
	s.Module.mu.RLock()
	current := cloneState(s.Module.state)
	s.Module.mu.RUnlock()
	if err := validateState(current); err != nil {
		return nil, err
	}
	return json.Marshal(current)
}

func (s RaftStateMachine) RestoreSnapshot(data []byte) error {
	if s.Module == nil {
		return fmt.Errorf("embedding catalog state machine is not configured")
	}
	if len(data) == 0 {
		return nil
	}
	var restored state
	if err := json.Unmarshal(data, &restored); err != nil {
		return fmt.Errorf("decode embedding catalog snapshot: %w", err)
	}
	normalizeState(&restored)
	if err := validateState(restored); err != nil {
		return fmt.Errorf("validate embedding catalog snapshot: %w", err)
	}
	s.Module.applyMu.Lock()
	defer s.Module.applyMu.Unlock()
	if err := s.Module.persistState(context.Background(), restored); err != nil {
		return err
	}
	s.Module.mu.Lock()
	s.Module.state = cloneState(restored)
	s.Module.mu.Unlock()
	return nil
}
