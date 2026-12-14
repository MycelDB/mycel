package cutover

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type ambiguousStateStore struct {
	state State
}

func (s *ambiguousStateStore) Load() (State, error) { return cloneState(s.state), nil }

func (s *ambiguousStateStore) CompareAndSwap(expectedRevision uint64, next State) error {
	return s.CompareAndSwapContext(context.Background(), expectedRevision, next)
}

func (s *ambiguousStateStore) CompareAndSwapContext(ctx context.Context, expectedRevision uint64, next State) error {
	if s.state.Revision != expectedRevision {
		return ErrConflict
	}
	s.state = cloneState(next)
	return context.DeadlineExceeded
}

type recordingLegacyWrites struct {
	values []bool
	err    error
}

func (r *recordingLegacyWrites) SetLegacyWritesEnabled(value bool) error {
	r.values = append(r.values, value)
	return r.err
}

func TestPromoteAndRollbackRequireExactServingPointerEvidence(t *testing.T) {
	controller := New()
	initial := controller.State()
	if initial.Authority != AuthorityLegacy || !initial.LegacyWritesEnabled {
		t.Fatalf("initial state = %+v", initial)
	}
	if _, err := controller.Promote(Evidence{ExpectedRevision: initial.Revision, TargetReady: true, EquivalenceQualified: false, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version"}}); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("unqualified promotion error = %v", err)
	}
	promoted, err := controller.Promote(Evidence{ExpectedRevision: initial.Revision, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version-b", "version-a"}})
	if err != nil {
		t.Fatal(err)
	}
	if promoted.Authority != AuthorityNative || promoted.LegacyWritesEnabled || promoted.Revision != initial.Revision+1 || promoted.CompleteIndexVersionIDs[0] != "version-a" {
		t.Fatalf("promoted state = %+v", promoted)
	}
	if _, err := controller.Rollback(RollbackEvidence{ExpectedRevision: initial.Revision, LegacyCaughtUp: true, CatchupRevision: 10, CatchupDigest: "catchup"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale rollback error = %v", err)
	}
	if _, err := controller.Rollback(RollbackEvidence{ExpectedRevision: promoted.Revision}); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("uncaught-up rollback error = %v", err)
	}
	rolledBack, err := controller.Rollback(RollbackEvidence{ExpectedRevision: promoted.Revision, LegacyCaughtUp: true, CatchupRevision: 10, CatchupDigest: "catchup"})
	if err != nil {
		t.Fatal(err)
	}
	if rolledBack.Authority != AuthorityLegacy || !rolledBack.LegacyWritesEnabled || rolledBack.Revision != promoted.Revision+1 {
		t.Fatalf("rollback state = %+v", rolledBack)
	}
}

func TestPersistentControllerRestoresAuthorityAndLegacyWriteGate(t *testing.T) {
	store, err := NewFileStore(filepath.Join(t.TempDir(), "cutover", "state.json"))
	if err != nil {
		t.Fatal(err)
	}
	writes := &recordingLegacyWrites{}
	controller, err := NewPersistent(store, writes)
	if err != nil {
		t.Fatal(err)
	}
	if state := controller.State(); state.Authority != AuthorityLegacy || state.Revision != 1 || len(writes.values) != 1 || !writes.values[0] {
		t.Fatalf("initial persisted state=%+v writes=%v", state, writes.values)
	}
	promoted, err := controller.Promote(Evidence{ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version"}})
	if err != nil {
		t.Fatal(err)
	}
	restartedWrites := &recordingLegacyWrites{}
	restarted, err := NewPersistent(store, restartedWrites)
	if err != nil {
		t.Fatal(err)
	}
	if state := restarted.State(); state.Authority != AuthorityNative || state.Revision != promoted.Revision || len(restartedWrites.values) != 1 || restartedWrites.values[0] {
		t.Fatalf("restarted state=%+v writes=%v", state, restartedWrites.values)
	}
	rolledBack, err := restarted.Rollback(RollbackEvidence{ExpectedRevision: promoted.Revision, LegacyCaughtUp: true, CatchupRevision: 20, CatchupDigest: "catchup"})
	if err != nil {
		t.Fatal(err)
	}
	final, err := NewPersistent(store, &recordingLegacyWrites{})
	if err != nil {
		t.Fatal(err)
	}
	if state := final.State(); state.Authority != AuthorityLegacy || state.Revision != rolledBack.Revision || !state.LegacyWritesEnabled {
		t.Fatalf("persisted rollback state=%+v", state)
	}
}

func TestPromotionAmbiguousOutcomeKeepsWritesClosedUntilAuthorityIsRead(t *testing.T) {
	store := &ambiguousStateStore{state: State{Authority: AuthorityLegacy, Revision: 1, LegacyWritesEnabled: true}}
	writes := &recordingLegacyWrites{}
	controller, err := NewPersistent(store, writes)
	if err != nil {
		t.Fatal(err)
	}
	_, err = controller.PromoteContext(context.Background(), Evidence{
		ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true,
		QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version"},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("promotion error=%v", err)
	}
	if writes.values[len(writes.values)-1] {
		t.Fatalf("legacy writes reopened after ambiguous promotion: %v", writes.values)
	}
	state, err := controller.StateContext(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state.Authority != AuthorityNative || state.Revision != 2 || writes.values[len(writes.values)-1] {
		t.Fatalf("resolved state=%+v writes=%v", state, writes.values)
	}
}

func TestPersistentControllerFailsClosedForCorruptOrConflictingState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	controller, err := NewPersistent(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.CompareAndSwap(0, State{Authority: AuthorityLegacy, Revision: 1, LegacyWritesEnabled: true}); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale persistent CAS error=%v", err)
	}
	if err := os.WriteFile(path, []byte(`{"version":1,"state":{},"checksum":"invalid"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewPersistent(store, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("corrupt persistent state error=%v", err)
	}
	if state := controller.State(); state.Authority != AuthorityLegacy || state.Revision != 1 {
		t.Fatalf("existing controller changed after external corruption: %+v", state)
	}
}

func TestPromotionAndRollbackApplyLegacyWriteGateAtomically(t *testing.T) {
	writes := &recordingLegacyWrites{}
	controller := NewWithLegacyWrites(writes)
	promoted, err := controller.Promote(Evidence{ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(writes.values) != 1 || writes.values[0] || promoted.LegacyWritesEnabled {
		t.Fatalf("promotion writes=%v state=%+v", writes.values, promoted)
	}
	rolledBack, err := controller.Rollback(RollbackEvidence{ExpectedRevision: promoted.Revision, LegacyCaughtUp: true, CatchupRevision: 10, CatchupDigest: "catchup"})
	if err != nil {
		t.Fatal(err)
	}
	if len(writes.values) != 2 || !writes.values[1] || !rolledBack.LegacyWritesEnabled {
		t.Fatalf("rollback writes=%v state=%+v", writes.values, rolledBack)
	}

	failedWrites := &recordingLegacyWrites{err: errors.New("write gate unavailable")}
	failed := NewWithLegacyWrites(failedWrites)
	if _, err := failed.Promote(Evidence{ExpectedRevision: 1, TargetReady: true, EquivalenceQualified: true, RollbackReady: true, QualificationDigest: "digest", CompleteIndexVersionIDs: []string{"version"}}); !errors.Is(err, ErrPrecondition) {
		t.Fatalf("promotion gate error=%v", err)
	}
	if state := failed.State(); state.Authority != AuthorityLegacy || state.Revision != 1 || !state.LegacyWritesEnabled {
		t.Fatalf("failed promotion changed state=%+v", state)
	}
}
