package admin

import (
	"encoding/json"
	"errors"
	"fmt"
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
	if err := json.Unmarshal(raw, &value); err != nil || value.Version != 1 {
		return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: decode state", errRetrievalMaintenanceState)
	}
	out := retrievalMaintenanceStateSnapshot{Operations: make([]retrievalMaintenanceStateRecord, 0, len(value.Operations))}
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
		kind := adminv1.RetrievalMaintenanceKind(record.Kind)
		if strings.TrimSpace(operation.GetOperationId()) == "" || operation.GetScope() == nil || strings.TrimSpace(operation.GetScope().GetSpaceId()) == "" || strings.TrimSpace(operation.GetScope().GetDomainId()) == "" || kind == adminv1.RetrievalMaintenanceKind_RETRIEVAL_MAINTENANCE_KIND_UNSPECIFIED || record.Sequence == 0 {
			return retrievalMaintenanceStateSnapshot{}, fmt.Errorf("%w: invalid operation", errRetrievalMaintenanceState)
		}
		out.Operations = append(out.Operations, retrievalMaintenanceStateRecord{Operation: operation, Digest: record.Digest, Kind: kind, Target: target, Sequence: record.Sequence})
	}
	return out, nil
}

func (s *retrievalMaintenanceFileStateStore) Save(snapshot retrievalMaintenanceStateSnapshot) error {
	records := append([]retrievalMaintenanceStateRecord(nil), snapshot.Operations...)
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
