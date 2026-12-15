package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

var ErrState = errors.New("retrieval storage: operation state unavailable")

type StateSnapshot struct {
	Operations  []Operation
	Idempotency map[string]StateIdempotencyRecord
}

type StateIdempotencyRecord struct {
	Digest      [32]byte
	OperationID string
}

type StateStore interface {
	Load() (StateSnapshot, error)
	Save(StateSnapshot) error
}

type FileStateStore struct {
	path string
}

func NewFileStateStore(path string) (*FileStateStore, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("retrieval storage operation state path is required")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("%w: resolve operation state path", ErrState)
	}
	return &FileStateStore{path: filepath.Clean(absolute)}, nil
}

type fileState struct {
	Version     uint32                            `json:"version"`
	Operations  []Operation                       `json:"operations"`
	Idempotency map[string]StateIdempotencyRecord `json:"idempotency"`
}

func (s *FileStateStore) Load() (StateSnapshot, error) {
	raw, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return StateSnapshot{Idempotency: map[string]StateIdempotencyRecord{}}, nil
	}
	if err != nil {
		return StateSnapshot{}, fmt.Errorf("%w: read operation state", ErrState)
	}
	var value fileState
	if err := json.Unmarshal(raw, &value); err != nil || value.Version != 1 {
		return StateSnapshot{}, fmt.Errorf("%w: decode operation state", ErrState)
	}
	if value.Idempotency == nil {
		value.Idempotency = map[string]StateIdempotencyRecord{}
	}
	return StateSnapshot{Operations: append([]Operation(nil), value.Operations...), Idempotency: value.Idempotency}, nil
}

func (s *FileStateStore) Save(snapshot StateSnapshot) error {
	operations := append([]Operation(nil), snapshot.Operations...)
	sort.Slice(operations, func(a, b int) bool { return operations[a].OperationID < operations[b].OperationID })
	value := fileState{Version: 1, Operations: operations, Idempotency: snapshot.Idempotency}
	raw, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("%w: encode operation state", ErrState)
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return fmt.Errorf("%w: create operation state directory", ErrState)
	}
	temporary, err := os.CreateTemp(filepath.Dir(s.path), ".retrieval-storage-state-*")
	if err != nil {
		return fmt.Errorf("%w: create temporary operation state", ErrState)
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err := temporary.Chmod(0o600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: secure temporary operation state", ErrState)
	}
	if _, err := temporary.Write(raw); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: write operation state", ErrState)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: sync operation state", ErrState)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("%w: close operation state", ErrState)
	}
	if err := os.Rename(temporaryPath, s.path); err != nil {
		return fmt.Errorf("%w: publish operation state", ErrState)
	}
	return nil
}
