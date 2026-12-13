package portunus

import (
	"sync"
	"sync/atomic"
	"time"
)

// deadline signals expiry through a channel, modeled on net.Pipe's
// pipeDeadline: wait() returns a channel that is closed once the deadline
// passes, and an update replaces it only once it has closed.
//
// The zero value is a stream with no deadline set. The timer is created only
// when one is actually armed, and the channel only then or when a caller
// parks on it, because most streams never set a deadline and every stream
// would otherwise pay two allocations for the possibility.
type deadline struct {
	mu     sync.Mutex
	timer  *time.Timer
	cancel chan struct{} // nil until armed or waited on; closed once expired

	// armed reports whether a deadline is set, so the hot path can skip mu
	// when none is. Stored under mu, so concurrent sets cannot leave it
	// disagreeing with cancel.
	armed atomic.Bool
}

// set moves the deadline. The zero time clears it.
func (d *deadline) set(t time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.armed.Store(!t.IsZero())

	if d.timer != nil && !d.timer.Stop() {
		<-d.cancel // timer fired between Stop and lock; wait for the close
	}
	d.timer = nil

	if t.IsZero() {
		if isClosedChan(d.cancel) {
			d.cancel = make(chan struct{})
		}
		return
	}
	// Arming a real deadline: this is where the channel comes into
	// existence, and where an expired one is replaced.
	if d.cancel == nil || isClosedChan(d.cancel) {
		d.cancel = make(chan struct{})
	}
	if dur := time.Until(t); dur > 0 {
		cancel := d.cancel
		d.timer = time.AfterFunc(dur, func() { close(cancel) })
		return
	}
	close(d.cancel) // already passed
}

// wait returns the channel closed on expiry, creating it if no deadline was
// ever armed, so a caller parked on it is woken by any later set() that
// expires it. set() only replaces a channel already closed.
func (d *deadline) wait() chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.cancel == nil {
		d.cancel = make(chan struct{})
	}
	return d.cancel
}

func isClosedChan(c <-chan struct{}) bool {
	select {
	case <-c:
		return true
	default:
		return false
	}
}
