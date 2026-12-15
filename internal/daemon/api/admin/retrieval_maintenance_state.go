package admin

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	adminv1 "github.com/myceldb/mycel/internal/gen/mycel/admin/v1"
	commonv1 "github.com/myceldb/mycel/internal/gen/mycel/common/v1"
	"google.golang.org/protobuf/proto"
)

var errRetrievalMaintenanceState = errors.New("retrieval maintenance operation state unavailable")

type retrievalMaintenanceStateRecord struct {
	Operation *commonv1.LongRunningOperation
	Digest    string
	Kind      adminv1.RetrievalMaintenanceKind
	Target    *adminv1.RetrievalMaintenanceTarget
	Sequence  uint64
}

type retrievalMaintenanceStateSnapshot struct {
	Operations []retrievalMaintenanceStateRecord
}

type retrievalMaintenanceStateStore interface {
	Load() (retrievalMaintenanceStateSnapshot, error)
	Save(retrievalMaintenanceStateSnapshot) error
}

type retrievalMaintenanceFileStateStore struct {
	path string
}

func newRetrievalMaintenanceFileStateStore(path string) (*retrievalMaintenanceFileStateStore, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("retrieval maintenance operation state path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve state path", errRetrievalMaintenanceState)
	}
	return &retrievalMaintenanceFileStateStore{path: filepath.Clean(absolute)}, nil
}

type retrievalMaintenanceFileRecord struct {
	Operation []byte `json:"operation"`
	Digest    string `json:"digest"`
	Kind      int32  `json:"kind"`
	Target    []byte `json:"target"`
	Sequence  uint64 `json:"sequence"`
}

type retrievalMaintenanceFileState struct {
	Version    uint32                           `json:"version"`
	Operations []retrievalMaintenanceFileRecord `json:"operations"`
}

func (s *retrievalMaintenanceFileStateStore) Load() (retrievalMaintenanceStateSnapshot, error) {
	raw, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return retrievalMaintenanceStateSnapshot{}, nil
	}
	if err != nil {
		return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: read state", errRetrievalMaintenanceState)
	}
	var value retrievalMaintenanceFileState
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&value); err != nil || value.Version != 1 {
		return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: decode state", errRetrievalMaintenanceState)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: trailing state content", errRetrievalMaintenanceState)
	}
	out := retrievalMaintenanceStateSnapshot{Operations: make([]retrievalMaintenanceStateRecord, 0, len(value.Operations))}
	seen := make(map[string]struct{}, len(value.Operations))
	for _, record := range value.Operations {
		operation := &commonv1.LongRunningOperation{}
		if err := proto.Unmarshal(record.Operation, operation); err != nil {
			return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: decode operation", errRetrievalMaintenanceState)
		}
		target := &adminv1.RetrievalMaintenanceTarget{}
		if len(record.Target) != 0 {
			if err := proto.Unmarshal(record.Target, target); err != nil {
				return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: decode target", errRetrievalMaintenanceState)
			}
		}
		value := retrievalMaintenanceStateRecord{Operation: operation, Digest: record.Digest, Kind: adminv1.RetrievalMaintenanceKind(record.Kind), Target: target, Sequence: record.Sequence}
		if err := validateRetrievalMaintenanceStateRecord(value); err != nil {
			return retrievalMaintenanceStateSnapshot{}, err
		}
		if _, duplicate := seen[operation.GetOperationId()]; duplicate {
			return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: duplicate operation", errRetrievalMaintenanceState)
		}
		seen[operation.GetOperationId()] = struct{}{}
		out.Operations = append(out.Operations, value)
	}
	return out, nil
}

func (s *retrievalMaintenanceFileStateStore) Save(snapshot retrievalMaintenanceStateSnapshot) error {
	records := append([]retrievalMaintenanceStateRecord(nil), snapshot.Operations...)
	seen := make(map[string]struct{}, len(records))
	for _, record := range records {
		if err := validateRetrievalMaintenanceStateRecord(record); err != nil {
			return err
		}
		if _, duplicate := seen[record.Operation.GetOperationId()]; duplicate {
			return fmt.Errorf("%w: duplicate operation", errRetrievalMaintenanceState)
		}
		seen[record.Operation.GetOperationId()] = struct{}{}
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].Operation.GetOperationId() < records[j].Operation.GetOperationId()
	})
	value := retrievalMaintenanceFileState{Version: 1, Operations: make([]retrievalMaintenanceFileRecord, 0, len(records))}
	for _, record := range records {
		operation, err := proto.Marshal(record.Operation)
		if err != nil {
			return fmt.Errorf("%w: encode operation", errRetrievalMaintenanceState)
		}
		target, err := proto.Marshal(record.Target)
		if err != nil {
			return fmt.Errorf("%w: encode target", errRetrievalMaintenanceState)
		}
		value.Operations = append(value.Operations, retrievalMaintenanceFileRecord{Operation: operation, Digest: record.Digest, Kind: int32(record.Kind), Target: target, Sequence: record.Sequence})
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("%w: encode state", errRetrievalMaintenanceState)
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return fmt.Errorf("%w: create state directory", errRetrievalMaintenanceState)
	}
	temporary, err := os.CreateTemp(filepath.Dir(s.path), ".retrieval-maintenance-state-*")
	if err != nil {
		return fmt.Errorf("%w: create temporary state", errRetrievalMaintenanceState)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: secure temporary state", errRetrievalMaintenanceState)
	}
	if _, err := temporary.Write(raw); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: write state", errRetrievalMaintenanceState)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: sync state", errRetrievalMaintenanceState)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("%w: close state", errRetrievalMaintenanceState)
	}
	if err := os.Rename(temporaryPath, s.path); err != nil {
		return fmt.Errorf("%w: publish state", errRetrievalMaintenanceState)
	}
	return nil
}

func validateRetrievalMaintenanceStateRecord(record retrievalMaintenanceStateRecord) error {
	operation := record.Operation
	if operation == nil || len(operation.ProtoReflect().GetUnknown()) != 0 || record.Target != nil && len(record.Target.ProtoReflect().GetUnknown()) != 0 {
		return fmt.Errorf("%w: invalid operation encoding", errRetrievalMaintenanceState)
	}
	operationID := operation.GetOperationId()
	scope := operation.GetScope()
	if operationID == "" || operationID != strings.TrimSpace(operationID) || scope == nil || scope.GetSpaceId() == "" || scope.GetSpaceId() != strings.TrimSpace(scope.GetSpaceId()) || scope.GetDomainId() == "" || scope.GetDomainId() != strings.TrimSpace(scope.GetDomainId()) || operation.GetTarget() == nil || record.Sequence == 0 {
		return fmt.Errorf("%w: invalid operation identity", errRetrievalMaintenanceState)
	}
	switch record.Kind {
	case adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_REBUILD,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_INDEX_COMPACTION,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_VECTOR_COMPACTION,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_MANAGED_GENERATION,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_EMBEDDING_BACKFILL,
		adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_RECONCILIATION:
	default:
		return fmt.Errorf("%w: unsupported operation kind", errRetrievalMaintenanceState)
	}
	if operation.GetOperationType() != record.Kind.String() || !proto.Equal(operation.GetTarget(), maintenanceTargetToOperationTarget(record.Target)) {
		return fmt.Errorf("%w: operation target binding mismatch", errRetrievalMaintenanceState)
	}
	if len(record.Digest) != 64 || record.Digest != strings.ToLower(record.Digest) {
		return fmt.Errorf("%w: invalid operation digest", errRetrievalMaintenanceState)
	}
	if _, err := hex.DecodeString(record.Digest); err != nil || record.Digest != retrievalMaintenanceOperationDigest(scope.GetSpaceId(), scope.GetDomainId(), record.Kind, record.Target) {
		return fmt.Errorf("%w: operation digest mismatch", errRetrievalMaintenanceState)
	}
	if operation.GetCreateTime() == nil || operation.GetCreateTime().CheckValid() != nil || operation.GetUpdateTime() == nil || operation.GetUpdateTime().CheckValid() != nil || operation.GetUpdateTime().AsTime().Before(operation.GetCreateTime().AsTime()) {
		return fmt.Errorf("%w: invalid operation timestamps", errRetrievalMaintenanceState)
	}
	switch operation.GetState() {
	case commonv1.OperationState_OPERATION_STATE_PENDING, commonv1.OperationState_OPERATION_STATE_RUNNING:
		if !operation.GetCancellable() || operation.GetTerminalError() != nil {
			return fmt.Errorf("%w: invalid active operation state", errRetrievalMaintenanceState)
		}
	case commonv1.OperationState_OPERATION_STATE_SUCCEEDED, commonv1.OperationState_OPERATION_STATE_CANCELLED:
		if operation.GetCancellable() || operation.GetTerminalError() != nil {
			return fmt.Errorf("%w: invalid terminal operation state", errRetrievalMaintenanceState)
		}
	case commonv1.OperationState_OPERATION_STATE_FAILED:
		if operation.GetCancellable() || operation.GetTerminalError() == nil || strings.TrimSpace(operation.GetTerminalError().GetReason()) == "" {
			return fmt.Errorf("%w: invalid failed operation state", errRetrievalMaintenanceState)
		}
	default:
		return fmt.Errorf("%w: unsupported operation state", errRetrievalMaintenanceState)
	}
	return nil
}
