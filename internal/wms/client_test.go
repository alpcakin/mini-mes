package wms

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/alpcakin/mini-mes/internal/wms/wmspb"
)

// fakeWMS gives the errors in order, then approves.
type fakeWMS struct {
	errs  []error
	calls int
}

func (f *fakeWMS) CheckLot(context.Context, *wmspb.CheckLotRequest, ...grpc.CallOption) (*wmspb.CheckLotResponse, error) {
	f.calls++
	if len(f.errs) > 0 {
		err := f.errs[0]
		f.errs = f.errs[1:]
		return nil, err
	}
	return &wmspb.CheckLotResponse{Approved: true}, nil
}

func testClient(f *fakeWMS) *Client {
	c := NewClient(f)
	c.backoff = time.Millisecond
	return c
}

var unavailable = status.Error(codes.Unavailable, "down")

func TestCheckRetriesTemporaryErrors(t *testing.T) {
	f := &fakeWMS{errs: []error{unavailable, unavailable}}
	res, err := testClient(f).Check(context.Background(), "L1")
	if err != nil || !res.Approved || f.calls != 3 {
		t.Fatalf("Check() = %+v, %v after %d calls", res, err, f.calls)
	}
}

func TestCheckDoesNotRetryOtherErrors(t *testing.T) {
	f := &fakeWMS{errs: []error{status.Error(codes.InvalidArgument, "bad lot")}}
	if _, err := testClient(f).Check(context.Background(), "L1"); err == nil || f.calls != 1 {
		t.Fatalf("Check() error = %v after %d calls", err, f.calls)
	}
}

func TestCheckUsesCache(t *testing.T) {
	f := &fakeWMS{}
	c := testClient(f)
	now := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }
	ctx := context.Background()

	if _, err := c.Check(ctx, "L1"); err != nil {
		t.Fatal(err)
	}
	if res, _ := c.Check(ctx, "L1"); !res.Cached || f.calls != 1 {
		t.Fatalf("second Check() = %+v after %d calls, want a cached answer", res, f.calls)
	}

	// The answer is old and the WMS is down: the old answer is used.
	now = now.Add(time.Hour)
	f.errs = []error{unavailable, unavailable, unavailable}
	if res, err := c.Check(ctx, "L1"); err != nil || !res.Cached || !res.Approved {
		t.Fatalf("Check() while WMS is down = %+v, %v", res, err)
	}
	// An unknown lot has no old answer.
	f.errs = []error{unavailable, unavailable, unavailable}
	if _, err := c.Check(ctx, "L2"); err == nil {
		t.Fatal("Check() of an unknown lot while WMS is down: no error")
	}
}

func TestCheckStopsWhenBreakerIsOpen(t *testing.T) {
	f := &fakeWMS{errs: make([]error, 100)}
	for i := range f.errs {
		f.errs[i] = unavailable
	}
	c := testClient(f)
	for range 3 {
		c.Check(context.Background(), "L1")
	}
	calls := f.calls
	_, err := c.Check(context.Background(), "L1")
	if !errors.Is(err, ErrBreakerOpen) || f.calls != calls {
		t.Fatalf("Check() error = %v, calls %d → %d; want no call", err, calls, f.calls)
	}
}
