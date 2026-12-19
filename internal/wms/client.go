// Package wms asks the warehouse system (WMS) if a cell lot is approved.
package wms

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/alpcakin/mini-mes/internal/breaker"
	"github.com/alpcakin/mini-mes/internal/wms/wmspb"
)

// ErrBreakerOpen means that the client did not call the WMS, because it
// failed too often in a row.
var ErrBreakerOpen = breaker.ErrOpen

// Result is the answer of the WMS for one lot.
type Result struct {
	Approved bool
	Reason   string
	// Cached is true when the answer came from the cache.
	Cached bool
}

// Client protects the processor from a slow or broken WMS:
//   - Each call has a time limit (a context deadline).
//   - A temporary error is tried again, with a short wait.
//   - The circuit breaker stops calls while the WMS is down.
//   - The cache keeps answers. When the WMS is down, an old answer is used.
type Client struct {
	rpc      wmspb.LotServiceClient
	breaker  *breaker.Breaker
	timeout  time.Duration
	attempts int
	backoff  time.Duration
	ttl      time.Duration
	now      func() time.Time

	mu    sync.Mutex
	cache map[string]entry
}

type entry struct {
	result Result
	at     time.Time
}

// NewClient returns a client with the default settings.
func NewClient(rpc wmspb.LotServiceClient) *Client {
	return &Client{
		rpc:      rpc,
		breaker:  breaker.New(5, 10*time.Second),
		timeout:  500 * time.Millisecond,
		attempts: 3,
		backoff:  100 * time.Millisecond,
		ttl:      5 * time.Minute,
		now:      time.Now,
		cache:    make(map[string]entry),
	}
}

// BreakerState returns the state of the circuit breaker.
func (c *Client) BreakerState() string { return c.breaker.State() }

// Check returns the answer for the lot. An error means that the WMS did not
// answer and that no old answer is known. The caller can try again later.
func (c *Client) Check(ctx context.Context, lot string) (Result, error) {
	c.mu.Lock()
	old, known := c.cache[lot]
	c.mu.Unlock()
	if known && c.now().Sub(old.at) < c.ttl {
		old.result.Cached = true
		return old.result, nil
	}

	res, err := c.call(ctx, lot)
	if err != nil {
		if known && ctx.Err() == nil {
			old.result.Cached = true
			return old.result, nil // An old answer is better than no answer.
		}
		return Result{}, err
	}
	c.mu.Lock()
	c.cache[lot] = entry{result: res, at: c.now()}
	c.mu.Unlock()
	return res, nil
}

func (c *Client) call(ctx context.Context, lot string) (Result, error) {
	var lastErr error
	for i := range c.attempts {
		if i > 0 {
			select {
			case <-ctx.Done():
				return Result{}, ctx.Err()
			case <-time.After(c.backoff << (i - 1)):
			}
		}
		var res Result
		err := c.breaker.Do(func() error {
			callCtx, cancel := context.WithTimeout(ctx, c.timeout)
			defer cancel()
			resp, err := c.rpc.CheckLot(callCtx, &wmspb.CheckLotRequest{Lot: lot})
			if err != nil {
				return err
			}
			res = Result{Approved: resp.GetApproved(), Reason: resp.GetReason()}
			return nil
		})
		if err == nil {
			return res, nil
		}
		lastErr = err
		if errors.Is(err, breaker.ErrOpen) || !temporary(err) {
			break
		}
	}
	return Result{}, fmt.Errorf("check lot %s: %w", lot, lastErr)
}

// temporary reports whether a new try can succeed.
func temporary(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
		return true
	}
	return false
}
