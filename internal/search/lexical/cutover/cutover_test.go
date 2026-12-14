package cutover

import (
	"errors"
	"testing"
)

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
	if _, err := controller.Rollback(initial.Revision); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale rollback error = %v", err)
	}
	rolledBack, err := controller.Rollback(promoted.Revision)
	if err != nil {
		t.Fatal(err)
	}
	if rolledBack.Authority != AuthorityLegacy || !rolledBack.LegacyWritesEnabled || rolledBack.Revision != promoted.Revision+1 {
		t.Fatalf("rollback state = %+v", rolledBack)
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
	rolledBack, err := controller.Rollback(promoted.Revision)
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
