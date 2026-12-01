package client

import "testing"

func TestCommitDrainWaitsForAlreadyAdmittedHandlers(t *testing.T) {
	svc := &TransactionService{}
	// Admit two separate commits so the drain must wait for both to leave.
	if !svc.commitDrain.enter() {
		t.Fatal("first commit was not admitted before drain")
	}
	if !svc.commitDrain.enter() {
		t.Fatal("second commit was not admitted before drain")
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
