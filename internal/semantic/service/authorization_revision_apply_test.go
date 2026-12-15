package service

import (
	"context"
	"testing"
)

type memoryAuthorizationRevision struct{ revision uint64 }

func (m *memoryAuthorizationRevision) AuthorizationRevision(context.Context) (uint64, error) {
	if m.revision == 0 {
		return 1, nil
	}
	return m.revision, nil
}
func (m *memoryAuthorizationRevision) AdvanceAuthorizationRevision(context.Context) (uint64, error) {
	m.revision++
	return m.revision, nil
}
func (m *memoryAuthorizationRevision) RestoreAuthorizationRevision(_ context.Context, revision uint64) error {
	m.revision = revision
	return nil
}

func TestSemanticAuthorizationRevisionApplyIsReplayStable(t *testing.T) {
	counter := &memoryAuthorizationRevision{revision: 4}
	if err := applySemanticAuthorizationRevision(context.Background(), counter, 5, "test"); err != nil {
		t.Fatal(err)
	}
	if err := applySemanticAuthorizationRevision(context.Background(), counter, 5, "test"); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if counter.revision != 5 {
		t.Fatalf("revision=%d, want 5", counter.revision)
	}
	if err := applySemanticAuthorizationRevision(context.Background(), counter, 7, "test"); err == nil {
		t.Fatal("revision gap was accepted")
	}
	if counter.revision != 5 {
		t.Fatalf("failed apply changed revision=%d", counter.revision)
	}
}
