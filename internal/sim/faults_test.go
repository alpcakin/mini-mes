package sim

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFaultsHandler(t *testing.T) {
	f := &Faults{}
	h := f.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/faults", strings.NewReader(`{"delay":"2s","error_rate":0.5}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT status = %d: %s", rec.Code, rec.Body)
	}
	if d, r := f.Get(); d != 2*time.Second || r != 0.5 {
		t.Fatalf("settings = %v, %v", d, r)
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/faults", strings.NewReader(`{"error_rate":3}`)))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad error rate: status = %d", rec.Code)
	}
}

func TestFaultsApply(t *testing.T) {
	f := &Faults{}
	f.Set(0, 1)
	if !f.Apply(nil) {
		t.Fatal("error rate 1 must fail")
	}
	f.Set(0, 0)
	if f.Apply(nil) {
		t.Fatal("error rate 0 must not fail")
	}
}
