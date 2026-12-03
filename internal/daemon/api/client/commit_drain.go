package client

import "sync"

// commitDrain controls shutdown admission at the handlers shared by public
// and forwarded calls. New write transactions are refused before stopping
// commit admission so already-open transactions have time to reach commit.
type commitDrain struct {
	mu                sync.Mutex
	writeBeginsClosed bool
	active            int
	done              chan struct{}
}

// StopWriteTransactionAdmission refuses new read-write BeginTransaction calls
// without interrupting already-open transactions or closing commit admission.
func (s *TransactionService) StopWriteTransactionAdmission() {
	d := &s.commitDrain
	d.mu.Lock()
	defer d.mu.Unlock()
	d.writeBeginsClosed = true
}

func (d *commitDrain) allowsWriteBegin() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return !d.writeBeginsClosed
}

func (d *commitDrain) enter() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.done != nil {
		return false
	}
	d.active++
	return true
}

func (d *commitDrain) leave() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.active--
	if d.active == 0 && d.done != nil {
		close(d.done)
	}
}

// BeginCommitDrain permanently stops admitting commits and returns a channel
// that closes when all previously admitted handlers have returned. The gRPC
// server must still drain its transports to send those handlers' replies.
func (s *TransactionService) BeginCommitDrain() <-chan struct{} {
	d := &s.commitDrain
	d.mu.Lock()
	defer d.mu.Unlock()
	d.writeBeginsClosed = true
	if d.done == nil {
		d.done = make(chan struct{})
		if d.active == 0 {
			close(d.done)
		}
	}
	return d.done
}
