// Package breaker is a circuit breaker. After too many failures in a row it
// "opens" and refuses calls for a time, so that a slow or broken service does
// not slow down its callers. Then it lets one trial call through: success
// closes it again, a failure opens it again.
package breaker

import (
	"errors"
	"sync"
	"time"
)

// ErrOpen means that the breaker refused the call without trying.
var ErrOpen = errors.New("circuit breaker is open")

// State names, for metrics and logs.
const (
	Closed   = "closed"
	Open     = "open"
	HalfOpen = "half_open"
)

// Breaker is safe for use by many goroutines.
type Breaker struct {
	threshold int
	openFor   time.Duration
	now       func() time.Time

	mu       sync.Mutex
	failures int
	openedAt time.Time
	trial    bool // A trial call is running.
}

// New returns a breaker that opens after threshold failures in a row and
// stays open for openFor.
func New(threshold int, openFor time.Duration) *Breaker {
	return &Breaker{threshold: threshold, openFor: openFor, now: time.Now}
}

// Do calls fn unless the breaker is open.
func (b *Breaker) Do(fn func() error) error {
	if err := b.allow(); err != nil {
		return err
	}
	err := fn()
	b.done(err == nil)
	return err
}

// State returns the current state.
func (b *Breaker) State() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state()
}

func (b *Breaker) state() string {
	switch {
	case b.failures < b.threshold:
		return Closed
	case b.now().Sub(b.openedAt) < b.openFor:
		return Open
	}
	return HalfOpen
}

func (b *Breaker) allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state() {
	case Open:
		return ErrOpen
	case HalfOpen:
		if b.trial {
			return ErrOpen // Only one trial call at a time.
		}
		b.trial = true
	}
	return nil
}

func (b *Breaker) done(ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.trial = false
	if ok {
		b.failures = 0
		return
	}
	b.failures++
	if b.failures >= b.threshold {
		b.openedAt = b.now()
	}
}
