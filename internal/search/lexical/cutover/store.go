package cutover

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/google/uuid"
)

const stateDocumentVersion = uint32(1)

var ErrStateNotFound = errors.New("lexical cutover: persisted state not found")

type StateStore interface {
	Load() (State, error)
	CompareAndSwap(expectedRevision uint64, next State) error
}

// LinearizableStateStore is implemented by replicated authorities that can
// fence a read through consensus before returning the locally applied state.
type LinearizableStateStore interface {
	StateStore
	LoadContext(context.Context) (State, error)
}

// ContextStateStore permits a replicated compare-and-swap to be bounded by the
// operator request while preserving the possibility of an ambiguous commit.
type ContextStateStore interface {
	StateStore
	CompareAndSwapContext(context.Context, uint64, State) error
}

type stateDocument struct {
	Version  uint32 `json:"version"`
	State    State  `json:"state"`
	Checksum string `json:"checksum"`
}

type FileStore struct {
	mu   sync.Mutex
	path string
}

func NewFileStore(path string) (*FileStore, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, ErrInvalid
	}
	return &FileStore{path: path}, nil
}

func (s *FileStore) Load() (State, error) {
	if s == nil {
		return State{}, ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadLocked()
}

func (s *FileStore) CompareAndSwap(expectedRevision uint64, next State) error {
	if s == nil || next.Revision == 0 || next.Revision != expectedRevision+1 {
		return ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	current, err := s.loadLocked()
	if errors.Is(err, ErrStateNotFound) {
		if expectedRevision != 0 {
			return ErrConflict
		}
	} else if err != nil {
		return err
	} else if current.Revision != expectedRevision {
		return ErrConflict
	}
	document, err := encodeStateDocument(next)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return err
	}
	temporary := s.path + ".tmp-" + uuid.NewString()
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(document)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, s.path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	directory, err := os.Open(filepath.Dir(s.path))
	if err != nil {
		return err
	}
	syncErr = directory.Sync()
	closeErr = directory.Close()
	return errors.Join(syncErr, closeErr)
}

func (s *FileStore) loadLocked() (State, error) {
	payload, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return State{}, ErrStateNotFound
	}
	if err != nil {
		return State{}, err
	}
	var document stateDocument
	decoder := json.NewDecoder(strings.NewReader(string(payload)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&document); err != nil || document.Version != stateDocumentVersion {
		return State{}, ErrInvalid
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return State{}, ErrInvalid
	}
	expected, err := stateChecksum(document.State)
	if err != nil || !strings.EqualFold(expected, document.Checksum) {
		return State{}, ErrInvalid
	}
	if err := validateState(document.State); err != nil {
		return State{}, err
	}
	return cloneState(document.State), nil
}

func encodeStateDocument(state State) ([]byte, error) {
	if err := validateState(state); err != nil {
		return nil, err
	}
	checksum, err := stateChecksum(state)
	if err != nil {
		return nil, err
	}
	return json.MarshalIndent(stateDocument{Version: stateDocumentVersion, State: state, Checksum: checksum}, "", "  ")
}

func stateChecksum(state State) (string, error) {
	payload, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func validateState(state State) error {
	if state.Revision == 0 || state.Authority != AuthorityLegacy && state.Authority != AuthorityNative {
		return ErrInvalid
	}
	ids, err := normalizeIDsAllowEmpty(state.CompleteIndexVersionIDs)
	if err != nil || !equalStrings(ids, state.CompleteIndexVersionIDs) {
		return ErrInvalid
	}
	revisions, err := normalizeSourceRevisions(state.SourceRevisions)
	if err != nil || !equalSourceRevisions(revisions, state.SourceRevisions) {
		return ErrInvalid
	}
	if state.QualificationDigest != strings.ToLower(strings.TrimSpace(state.QualificationDigest)) || state.RollbackCatchupDigest != strings.ToLower(strings.TrimSpace(state.RollbackCatchupDigest)) {
		return ErrInvalid
	}
	if state.Authority == AuthorityNative {
		if state.LegacyWritesEnabled || state.QualificationDigest == "" || len(state.CompleteIndexVersionIDs) == 0 || state.RollbackCatchupRevision != 0 || state.RollbackCatchupDigest != "" {
			return ErrInvalid
		}
	} else if !state.LegacyWritesEnabled {
		return ErrInvalid
	}
	if (state.RollbackCatchupRevision == 0) != (state.RollbackCatchupDigest == "") {
		return ErrInvalid
	}
	return nil
}

// ValidateState verifies a persisted or replicated serving authority value.
func ValidateState(state State) error { return validateState(state) }

func equalSourceRevisions(left, right map[string]uint64) bool {
	if len(left) != len(right) {
		return false
	}
	for scope, revision := range left {
		if right[scope] != revision {
			return false
		}
	}
	return true
}

func normalizeIDsAllowEmpty(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	return normalizeIDs(values)
}

func (s State) String() string {
	return fmt.Sprintf("%s@%d", s.Authority, s.Revision)
}

var _ StateStore = (*FileStore)(nil)
