// Package cutover owns the explicit lexical serving authority pointer for
// Phase 8. The pointer may be file-local for standalone operation or backed by
// system Raft for a cluster. It never mutates graph data or physical generations.
package cutover

import (
	"context"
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
	SourceRevisions         map[string]uint64
}

type RollbackEvidence struct {
	ExpectedRevision uint64
	LegacyCaughtUp   bool
	CatchupRevision  uint64
	CatchupDigest    string
}

type State struct {
	Authority               Authority
	Revision                uint64
	QualificationDigest     string
	CompleteIndexVersionIDs []string
	SourceRevisions         map[string]uint64
	RollbackCatchupRevision uint64
	RollbackCatchupDigest   string
	LegacyWritesEnabled     bool
}

type LegacyWriteController interface {
	SetLegacyWritesEnabled(bool) error
}

type Controller struct {
	mu           sync.RWMutex
	state        State
	legacyWrites LegacyWriteController
	store        StateStore
}

func New() *Controller { return NewWithLegacyWrites(nil) }

func NewWithLegacyWrites(legacyWrites LegacyWriteController) *Controller {
	return &Controller{state: State{Authority: AuthorityLegacy, Revision: 1, LegacyWritesEnabled: true}, legacyWrites: legacyWrites}
}

func NewPersistent(store StateStore, legacyWrites LegacyWriteController) (*Controller, error) {
	if store == nil {
		return nil, ErrInvalid
	}
	state, err := store.Load()
	if errors.Is(err, ErrStateNotFound) {
		state = State{Authority: AuthorityLegacy, Revision: 1, LegacyWritesEnabled: true}
		if err := store.CompareAndSwap(0, state); err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	}
	if err := validateState(state); err != nil {
		return nil, err
	}
	if legacyWrites != nil {
		if err := legacyWrites.SetLegacyWritesEnabled(state.LegacyWritesEnabled); err != nil {
			return nil, errors.Join(ErrPrecondition, err)
		}
	}
	return &Controller{state: cloneState(state), legacyWrites: legacyWrites, store: store}, nil
}

func (c *Controller) State() State {
	if c == nil {
		return State{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	state, err := c.loadLocked(context.Background(), false)
	if err == nil {
		if equalStates(c.state, state) || c.legacyWrites == nil || c.legacyWrites.SetLegacyWritesEnabled(state.LegacyWritesEnabled) == nil {
			c.state = state
		}
	}
	return cloneState(c.state)
}

// StateContext returns the current serving authority. Replicated stores fence
// the read through consensus so callers never select a stale serving family.
func (c *Controller) StateContext(ctx context.Context) (State, error) {
	if c == nil {
		return State{}, ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	state, err := c.loadLocked(ctx, true)
	if err != nil {
		return State{}, err
	}
	if c.legacyWrites != nil && !equalStates(c.state, state) {
		if err := c.legacyWrites.SetLegacyWritesEnabled(state.LegacyWritesEnabled); err != nil {
			return State{}, errors.Join(ErrPrecondition, err)
		}
	}
	c.state = state
	return cloneState(state), nil
}

func (c *Controller) loadLocked(ctx context.Context, linearizable bool) (State, error) {
	if c.store == nil {
		return cloneState(c.state), nil
	}
	var (
		state State
		err   error
	)
	if linearizable {
		if store, ok := c.store.(LinearizableStateStore); ok {
			state, err = store.LoadContext(ctx)
		} else {
			state, err = c.store.Load()
		}
	} else {
		state, err = c.store.Load()
	}
	if err != nil {
		return State{}, err
	}
	if err := validateState(state); err != nil {
		return State{}, err
	}
	return cloneState(state), nil
}

func (c *Controller) Promote(evidence Evidence) (State, error) {
	return c.PromoteContext(context.Background(), evidence)
}

func (c *Controller) PromoteContext(ctx context.Context, evidence Evidence) (State, error) {
	if c == nil {
		return State{}, ErrInvalid
	}
	evidence.QualificationDigest = strings.ToLower(strings.TrimSpace(evidence.QualificationDigest))
	ids, err := normalizeIDs(evidence.CompleteIndexVersionIDs)
	if err != nil || evidence.QualificationDigest == "" {
		return State{}, ErrInvalid
	}
	sourceRevisions, err := normalizeSourceRevisions(evidence.SourceRevisions)
	if err != nil {
		return State{}, err
	}
	if !evidence.TargetReady || !evidence.EquivalenceQualified || !evidence.RollbackReady {
		return State{}, ErrPrecondition
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	current, err := c.loadLocked(context.Background(), false)
	if err != nil {
		return State{}, err
	}
	c.state = current
	if evidence.ExpectedRevision != current.Revision {
		return State{}, ErrConflict
	}
	if current.Authority == AuthorityNative {
		if current.QualificationDigest == evidence.QualificationDigest && equalStrings(current.CompleteIndexVersionIDs, ids) && equalSourceRevisions(current.SourceRevisions, sourceRevisions) {
			return cloneState(current), nil
		}
		return State{}, ErrConflict
	}
	if c.legacyWrites != nil {
		if err := c.legacyWrites.SetLegacyWritesEnabled(false); err != nil {
			return State{}, errors.Join(ErrPrecondition, err)
		}
	}
	next := State{Authority: AuthorityNative, Revision: current.Revision + 1, QualificationDigest: evidence.QualificationDigest, CompleteIndexVersionIDs: ids, SourceRevisions: sourceRevisions, LegacyWritesEnabled: false}
	if c.store != nil {
		var persistErr error
		if store, ok := c.store.(ContextStateStore); ok {
			persistErr = store.CompareAndSwapContext(ctx, current.Revision, next)
		} else {
			persistErr = c.store.CompareAndSwap(current.Revision, next)
		}
		if persistErr != nil {
			if _, replicated := c.store.(ContextStateStore); !replicated && c.legacyWrites != nil {
				_ = c.legacyWrites.SetLegacyWritesEnabled(true)
			}
			return State{}, persistErr
		}
	}
	c.state = next
	return cloneState(c.state), nil
}

func (c *Controller) Rollback(evidence RollbackEvidence) (State, error) {
	return c.RollbackContext(context.Background(), evidence)
}

func (c *Controller) RollbackContext(ctx context.Context, evidence RollbackEvidence) (State, error) {
	if c == nil {
		return State{}, ErrInvalid
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	evidence.CatchupDigest = strings.ToLower(strings.TrimSpace(evidence.CatchupDigest))
	current, err := c.loadLocked(context.Background(), false)
	if err != nil {
		return State{}, err
	}
	c.state = current
	if evidence.ExpectedRevision != current.Revision {
		return State{}, ErrConflict
	}
	if current.Authority == AuthorityLegacy {
		return cloneState(current), nil
	}
	if !evidence.LegacyCaughtUp || evidence.CatchupRevision == 0 || evidence.CatchupDigest == "" {
		return State{}, ErrPrecondition
	}
	previous := cloneState(current)
	next := cloneState(current)
	next.Authority = AuthorityLegacy
	next.Revision++
	next.RollbackCatchupRevision = evidence.CatchupRevision
	next.RollbackCatchupDigest = evidence.CatchupDigest
	next.LegacyWritesEnabled = true
	if c.store != nil {
		var persistErr error
		if store, ok := c.store.(ContextStateStore); ok {
			persistErr = store.CompareAndSwapContext(ctx, current.Revision, next)
		} else {
			persistErr = c.store.CompareAndSwap(current.Revision, next)
		}
		if persistErr != nil {
			return State{}, persistErr
		}
	}
	if c.legacyWrites != nil {
		if err := c.legacyWrites.SetLegacyWritesEnabled(true); err != nil {
			if c.store != nil {
				compensating := previous
				compensating.Revision = next.Revision + 1
				if persistErr := c.store.CompareAndSwap(next.Revision, compensating); persistErr != nil {
					return State{}, errors.Join(ErrPrecondition, err, persistErr)
				}
				c.state = compensating
			} else {
				c.state = previous
			}
			return State{}, errors.Join(ErrPrecondition, err)
		}
	}
	c.state = next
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
	if value.SourceRevisions != nil {
		value.SourceRevisions = make(map[string]uint64, len(value.SourceRevisions))
		for scope, revision := range value.SourceRevisions {
			value.SourceRevisions[scope] = revision
		}
	}
	return value
}

func normalizeSourceRevisions(values map[string]uint64) (map[string]uint64, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make(map[string]uint64, len(values))
	for scope, revision := range values {
		scope = strings.ToLower(strings.TrimSpace(scope))
		if scope == "" || revision == 0 {
			return nil, ErrInvalid
		}
		if _, exists := out[scope]; exists {
			return nil, ErrInvalid
		}
		out[scope] = revision
	}
	return out, nil
}

func equalStates(left, right State) bool {
	return left.Authority == right.Authority && left.Revision == right.Revision && left.QualificationDigest == right.QualificationDigest &&
		equalStrings(left.CompleteIndexVersionIDs, right.CompleteIndexVersionIDs) && equalSourceRevisions(left.SourceRevisions, right.SourceRevisions) &&
		left.RollbackCatchupRevision == right.RollbackCatchupRevision && left.RollbackCatchupDigest == right.RollbackCatchupDigest &&
		left.LegacyWritesEnabled == right.LegacyWritesEnabled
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
