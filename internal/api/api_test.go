package api

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alpcakin/mini-mes/internal/store"
)

// fakeStore keeps work orders in memory.
type fakeStore struct {
	orders map[string]store.WorkOrder
	// stationCalls counts the calls of Stations.
	stationCalls atomic.Int64
}

func (f *fakeStore) PutWorkOrder(_ context.Context, w store.WorkOrder) (bool, error) {
	if old, ok := f.orders[w.ID]; ok {
		if old != w {
			return false, store.ErrConflict
		}
		return false, nil
	}
	f.orders[w.ID] = w
	return true, nil
}

func (f *fakeStore) WorkOrders(context.Context) ([]store.Progress, error) {
	var list []store.Progress
	for _, w := range f.orders {
		list = append(list, store.Progress{WorkOrder: w, Finished: 1})
	}
	return list, nil
}

func (f *fakeStore) WorkOrderProgress(_ context.Context, id string) (store.Progress, error) {
	w, ok := f.orders[id]
	if !ok {
		return store.Progress{}, store.ErrNotFound
	}
	return store.Progress{WorkOrder: w}, nil
}

func (f *fakeStore) Product(_ context.Context, serial string) (store.History, error) {
	if serial != "P-1" {
		return store.History{}, store.ErrNotFound
	}
	return store.History{Serial: "P-1", Kind: "pack"}, nil
}

func (f *fakeStore) RecentProducts(_ context.Context, kind string, limit int) ([]store.ProductSummary, error) {
	list := []store.ProductSummary{{Serial: "P-1", Kind: "pack"}, {Serial: "M-1", Kind: "module"}}
	if kind != "" {
		list = slices.DeleteFunc(list, func(p store.ProductSummary) bool { return p.Kind != kind })
	}
	return list[:min(limit, len(list))], nil
}

func (f *fakeStore) Recall(_ context.Context, lot string) ([]store.RecallItem, error) {
	return []store.RecallItem{{Module: "M-1", Pack: "P-1"}, {Module: "M-2", Pack: "P-1"}, {Module: "M-3"}}, nil
}

func (f *fakeStore) Stations(context.Context, time.Time, time.Time) ([]store.StationStats, error) {
	f.stationCalls.Add(1)
	return []store.StationStats{
		{Station: "welding", Running: false},
		{Station: "final_test", Running: true, Output: 6, Faults: 4, FaultRate: 0.4},
	}, nil
}

func newTestServer(t *testing.T) *httptest.Server {
	mux := http.NewServeMux()
	New(&fakeStore{orders: map[string]store.WorkOrder{}}, Config{LiveInterval: 10 * time.Millisecond}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func do(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var sb strings.Builder
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		sb.WriteString(sc.Text())
	}
	return resp.StatusCode, sb.String()
}

func TestPutWorkOrder(t *testing.T) {
	srv := newTestServer(t)
	url := srv.URL + "/api/work-orders/WO-1"
	tests := []struct {
		name string
		url  string
		body string
		want int
	}{
		{"new order", url, `{"quantity":10,"modules_per_pack":2}`, http.StatusCreated},
		{"same order again", url, `{"quantity":10,"modules_per_pack":2}`, http.StatusOK},
		{"changed order", url, `{"quantity":11,"modules_per_pack":2}`, http.StatusConflict},
		{"no quantity", url, `{"modules_per_pack":2}`, http.StatusBadRequest},
		{"unknown field", url, `{"quantity":1,"modules_per_pack":2,"x":1}`, http.StatusBadRequest},
		{"bad ID", srv.URL + "/api/work-orders/%20bad", `{"quantity":1,"modules_per_pack":2}`, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, body := do(t, http.MethodPut, tt.url, tt.body); got != tt.want {
				t.Fatalf("status = %d, want %d: %s", got, tt.want, body)
			}
		})
	}
}

func TestQueries(t *testing.T) {
	srv := newTestServer(t)
	tests := []struct {
		path     string
		want     int
		contains string
	}{
		{"/api/products/P-1", http.StatusOK, `"serial":"P-1"`},
		{"/api/products?kind=module&limit=5", http.StatusOK, `[{"serial":"M-1"`},
		{"/api/products?kind=cell", http.StatusBadRequest, "kind"},
		{"/api/products?limit=0", http.StatusBadRequest, "limit"},
		{"/api/products/nothing", http.StatusNotFound, "unknown product"},
		{"/api/work-orders/nothing", http.StatusNotFound, "unknown work order"},
		{"/api/recall?lot=L-1", http.StatusOK, `"packs":["P-1"]`},
		{"/api/recall", http.StatusBadRequest, "lot"},
		{"/api/stations?window=1h", http.StatusOK, `"station":"welding"`},
		{"/api/stations?window=forever", http.StatusBadRequest, "window"},
		{"/api/alarms", http.StatusOK, "welding is stopped"},
		{"/", http.StatusOK, "Battery pack line"},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			got, body := do(t, http.MethodGet, srv.URL+tt.path, "")
			if got != tt.want || !strings.Contains(body, tt.contains) {
				t.Fatalf("status = %d, body = %s; want %d with %q", got, body, tt.want, tt.contains)
			}
		})
	}
}

func TestAlarms(t *testing.T) {
	stations := []store.StationStats{
		{Station: "a", Running: false},
		{Station: "b", Running: true, Output: 6, Faults: 4, FaultRate: 0.4},
		{Station: "c", Running: true, Output: 0, Faults: 1, FaultRate: 1}, // too few operations
		{Station: "d", Running: true, Output: 9, Faults: 1, FaultRate: 0.1},
	}
	got := Alarms(stations, 0.2, 5)
	want := []string{"a:" + AlarmStationStopped, "b:" + AlarmFaultRate}
	if len(got) != len(want) {
		t.Fatalf("Alarms() = %+v", got)
	}
	for i, a := range got {
		if a.Station+":"+a.Kind != want[i] {
			t.Fatalf("Alarms() = %+v, want %v", got, want)
		}
	}
}

func TestLive(t *testing.T) {
	srv := newTestServer(t)
	resp, err := http.Get(srv.URL + "/api/live")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("Content-Type = %q", ct)
	}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(nil, 1<<20)
	for n := 0; n < 2; {
		if !sc.Scan() {
			t.Fatalf("stream ended: %v", sc.Err())
		}
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var snap Snapshot
		if err := json.Unmarshal([]byte(data), &snap); err != nil || len(snap.Alarms) != 2 {
			t.Fatalf("snapshot = %+v, %v", snap, err)
		}
		n++
	}
}

// TestLiveSharesQueries opens many live pages at the same time. They must
// share the database queries: the load must not grow with the number of pages.
func TestLiveSharesQueries(t *testing.T) {
	const pages, messages = 20, 3
	fs := &fakeStore{orders: map[string]store.WorkOrder{}}
	mux := http.NewServeMux()
	New(fs, Config{LiveInterval: 50 * time.Millisecond}).Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	var wg sync.WaitGroup
	for range pages {
		wg.Go(func() {
			resp, err := http.Get(srv.URL + "/api/live")
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			sc := bufio.NewScanner(resp.Body)
			sc.Buffer(nil, 1<<20)
			for n := 0; n < messages && sc.Scan(); {
				if strings.HasPrefix(sc.Text(), "data: ") {
					n++
				}
			}
		})
	}
	wg.Wait()
	// Without sharing, each page queries once for each message: 60 calls.
	if got := fs.stationCalls.Load(); got > 15 {
		t.Fatalf("Stations was called %d times for %d pages", got, pages)
	}
}
