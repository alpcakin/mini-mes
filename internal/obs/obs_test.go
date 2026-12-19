package obs

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRetry(t *testing.T) {
	calls := 0
	err := Retry(context.Background(), "connect", time.Millisecond, func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("not ready")
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("Retry() = %v after %d calls, want nil after 3", err, calls)
	}
}

func TestRetryStopsWithContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	down := errors.New("broker is down")
	err := Retry(ctx, "connect", time.Millisecond, func(context.Context) error { return down })
	if !errors.Is(err, down) {
		t.Fatalf("Retry() = %v, want the last error", err)
	}
}

// The liveness probe must not fail when a dependency is down: a restart does
// not repair the dependency. Only the readiness probe reports it.
func TestMuxProbes(t *testing.T) {
	mux := Mux(func(context.Context) error { return errors.New("database is down") })
	for path, want := range map[string]int{"/livez": http.StatusOK, "/healthz": http.StatusServiceUnavailable} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != want {
			t.Errorf("GET %s = %d, want %d", path, rec.Code, want)
		}
	}
}
