// Package sim holds the shared parts of the simulators of other factory
// systems. Each simulator can be made slow or unreliable on purpose, to test
// how the MES behaves.
package sim

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

// Faults are the failures that a simulator adds to each request.
type Faults struct {
	mu        sync.Mutex
	delay     time.Duration
	errorRate float64
}

// FaultsFromEnv reads DELAY (for example "300ms") and ERROR_RATE (0 to 1).
func FaultsFromEnv() (*Faults, error) {
	f := &Faults{}
	if v := os.Getenv("DELAY"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("DELAY: %w", err)
		}
		f.delay = d
	}
	if v := os.Getenv("ERROR_RATE"); v != "" {
		r, err := strconv.ParseFloat(v, 64)
		if err != nil || r < 0 || r > 1 {
			return nil, fmt.Errorf("ERROR_RATE must be a number from 0 to 1, not %q", v)
		}
		f.errorRate = r
	}
	return f, nil
}

// Get returns the current settings.
func (f *Faults) Get() (time.Duration, float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.delay, f.errorRate
}

// Set changes the settings while the simulator runs.
func (f *Faults) Set(delay time.Duration, errorRate float64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay, f.errorRate = delay, errorRate
}

// Apply waits for the delay and then reports whether this request must fail.
// It returns early when the request is cancelled.
func (f *Faults) Apply(done <-chan struct{}) (fail bool) {
	delay, rate := f.Get()
	if delay > 0 {
		select {
		case <-done:
		case <-time.After(delay):
		}
	}
	return rand.Float64() < rate //nolint:gosec // Not for security.
}

type settings struct {
	Delay     string  `json:"delay"`
	ErrorRate float64 `json:"error_rate"`
}

// Handler shows the settings (GET) and changes them (PUT with JSON, for
// example {"delay":"2s","error_rate":0.5}).
func (f *Faults) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet:
		case http.MethodPut:
			var s settings
			if err := json.NewDecoder(r.Body).Decode(&s); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			d, err := time.ParseDuration(s.Delay)
			if s.Delay == "" {
				d, err = 0, nil
			}
			if err != nil || d < 0 || s.ErrorRate < 0 || s.ErrorRate > 1 {
				http.Error(w, "delay must be a duration and error_rate a number from 0 to 1", http.StatusBadRequest)
				return
			}
			f.Set(d, s.ErrorRate)
		default:
			w.Header().Set("Allow", "GET, PUT")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		d, rate := f.Get()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(settings{Delay: d.String(), ErrorRate: rate}) //nolint:errcheck
	})
}
