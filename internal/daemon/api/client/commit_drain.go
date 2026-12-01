package client

import "sync"

// commitDrain tracks admitted commits at the handler shared by public and
// forwarded calls. Shutdown closes admission before waiting, while the gRPC
// server remains available to receive the Raft replies those calls need.
type commitDrain struct {
	mu     sync.Mutex
	active int
	done   chan struct{}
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
	if d.done == nil {
		d.done = make(chan struct{})
		if d.active == 0 {
			close(d.done)
		}
	}
	return d.done
}
