package breaker

import (
	"errors"
	"testing"
	"time"
)

func TestBreaker(t *testing.T) {
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	b := New(2, time.Minute)
	b.now = func() time.Time { return now }
	fail := func() error { return errors.New("down") }
	ok := func() error { return nil }

	b.Do(fail)
	if b.State() != Closed {
		t.Fatalf("after 1 failure: %s, want closed", b.State())
	}
	b.Do(fail)
	if err := b.Do(ok); !errors.Is(err, ErrOpen) {
		t.Fatalf("after 2 failures: error = %v, want ErrOpen", err)
	}

	now = now.Add(time.Minute)
	if b.State() != HalfOpen {
		t.Fatalf("after the wait: %s, want half_open", b.State())
	}
	// A failed trial opens the breaker again.
	b.Do(fail)
	if b.State() != Open {
		t.Fatalf("after a failed trial: %s, want open", b.State())
	}
	now = now.Add(time.Minute)
	if err := b.Do(ok); err != nil {
		t.Fatalf("trial call: %v", err)
	}
	if b.State() != Closed {
		t.Fatalf("after a good trial: %s, want closed", b.State())
	}
}
