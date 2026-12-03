package client

import "testing"

func TestWriteTransactionDrainKeepsCommitAdmissionOpen(t *testing.T) {
	svc := &TransactionService{}
	if !svc.commitDrain.allowsWriteBegin() {
		t.Fatal("write admission closed before shutdown")
	}
	svc.StopWriteTransactionAdmission()
	if svc.commitDrain.allowsWriteBegin() {
		t.Fatal("write admission stayed open during handoff")
	}
	if !svc.commitDrain.enter() {
		t.Fatal("commit admission closed during handoff")
	}
	svc.commitDrain.leave()
	svc.BeginCommitDrain()
	if svc.commitDrain.allowsWriteBegin() || svc.commitDrain.enter() {
		t.Fatal("write or commit admission reopened")
	}
}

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
