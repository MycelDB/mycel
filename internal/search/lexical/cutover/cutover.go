// Package cutover owns the explicit replica-local serving authority pointer for
// Phase 8. It never mutates authoritative graph data or physical generations.
package cutover

import (
	"errors"
	"sort"
	"strings"
	"sync"
)

var (
	ErrInvalid      = errors.New("lexical cutover: invalid evidence")
	ErrPrecondition = errors.New("lexical cutover: precondition failed")
	ErrConflict     = errors.New("lexical cutover: serving pointer changed")
)

type Authority string

const (
	AuthorityLegacy Authority = "LEGACY"
	AuthorityNative Authority = "NATIVE"
)

type Evidence struct {
	ExpectedRevision        uint64
	TargetReady             bool
	EquivalenceQualified    bool
	RollbackReady           bool
	QualificationDigest     string
	CompleteIndexVersionIDs []string
}

type State struct {
	Authority               Authority
	Revision                uint64
	QualificationDigest     string
	CompleteIndexVersionIDs []string
	LegacyWritesEnabled     bool
}

type LegacyWriteController interface {
	SetLegacyWritesEnabled(bool) error
}

type Controller struct {
	mu           sync.RWMutex
	state        State
	legacyWrites LegacyWriteController
}

func New() *Controller { return NewWithLegacyWrites(nil) }

func NewWithLegacyWrites(legacyWrites LegacyWriteController) *Controller {
	return &Controller{state: State{Authority: AuthorityLegacy, Revision: 1, LegacyWritesEnabled: true}, legacyWrites: legacyWrites}
}

func (c *Controller) State() State {
	if c == nil {
		return State{}
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneState(c.state)
}

func (c *Controller) Promote(evidence Evidence) (State, error) {
	if c == nil {
		return State{}, ErrInvalid
	}
	evidence.QualificationDigest = strings.ToLower(strings.TrimSpace(evidence.QualificationDigest))
	ids, err := normalizeIDs(evidence.CompleteIndexVersionIDs)
	if err != nil || evidence.QualificationDigest == "" {
		return State{}, ErrInvalid
	}
	if !evidence.TargetReady || !evidence.EquivalenceQualified || !evidence.RollbackReady {
		return State{}, ErrPrecondition
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if evidence.ExpectedRevision != c.state.Revision {
		return State{}, ErrConflict
	}
	if c.state.Authority == AuthorityNative {
		if c.state.QualificationDigest == evidence.QualificationDigest && equalStrings(c.state.CompleteIndexVersionIDs, ids) {
			return cloneState(c.state), nil
		}
		return State{}, ErrConflict
	}
	if c.legacyWrites != nil {
		if err := c.legacyWrites.SetLegacyWritesEnabled(false); err != nil {
			return State{}, errors.Join(ErrPrecondition, err)
		}
	}
	c.state = State{Authority: AuthorityNative, Revision: c.state.Revision + 1, QualificationDigest: evidence.QualificationDigest, CompleteIndexVersionIDs: ids, LegacyWritesEnabled: false}
	return cloneState(c.state), nil
}

func (c *Controller) Rollback(expectedRevision uint64) (State, error) {
	if c == nil {
		return State{}, ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if expectedRevision != c.state.Revision {
		return State{}, ErrConflict
	}
	if c.state.Authority == AuthorityLegacy {
		return cloneState(c.state), nil
	}
	if c.legacyWrites != nil {
		if err := c.legacyWrites.SetLegacyWritesEnabled(true); err != nil {
			return State{}, errors.Join(ErrPrecondition, err)
		}
	}
	c.state.Authority = AuthorityLegacy
	c.state.Revision++
	c.state.LegacyWritesEnabled = true
	return cloneState(c.state), nil
}

func normalizeIDs(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, ErrInvalid
	}
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			return nil, ErrInvalid
		}
		seen[value] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for value := range seen {
		out = append(out, value)
	}
	sort.Strings(out)
	return out, nil
}

func cloneState(value State) State {
	value.CompleteIndexVersionIDs = append([]string(nil), value.CompleteIndexVersionIDs...)
	return value
}

func equalStrings(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
