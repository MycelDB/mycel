package client

import "testing"

func TestCommitDrainWaitsForAlreadyAdmittedHandlers(t *testing.T) {
	svc := &TransactionService{}
	if !svc.commitDrain.enter() || !svc.commitDrain.enter() {
		t.Fatal("commit admission closed before drain")
	}
	done := svc.BeginCommitDrain()
	if svc.commitDrain.enter() || done != svc.BeginCommitDrain() {
		t.Fatal("commit drain did not close admission permanently")
	}
	svc.commitDrain.leave()
	select {
	case <-done:
		t.Fatal("drain completed with a commit still active")
	default:
	}
	svc.commitDrain.leave()
	select {
	case <-done:
	default:
		t.Fatal("drain did not complete")
	}
	if svc.commitDrain.enter() {
		t.Fatal("commit admission reopened")
	}
}
