package erp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alpcakin/mini-mes/internal/sim"
	"github.com/alpcakin/mini-mes/internal/store"
)

func TestReportCountsOnce(t *testing.T) {
	s := NewSim(&sim.Faults{})
	mux := http.NewServeMux()
	s.Register(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c := NewClient(srv.URL)
	r := store.Report{ID: "r1", WorkOrderID: "WO-1", Serial: "P-1", Result: "finished", OccurredAt: time.Now()}
	for range 2 {
		if err := c.SendReport(context.Background(), r); err != nil {
			t.Fatal(err)
		}
	}
	if got := s.Totals()["WO-1"]["finished"]; got != 1 {
		t.Fatalf("finished = %d, want 1", got)
	}

	s.Faults.Set(0, 1)
	if err := c.SendReport(context.Background(), r); err == nil {
		t.Fatal("SendReport() with a failing order system: no error")
	}
}

func TestParseOrders(t *testing.T) {
	orders, err := ParseOrders("WO-1:20:2, WO-2:5:3")
	if err != nil || len(orders) != 2 || orders[1] != (store.WorkOrder{ID: "WO-2", Quantity: 5, ModulesPerPack: 3}) {
		t.Fatalf("ParseOrders() = %+v, %v", orders, err)
	}
	for _, bad := range []string{"WO-1", "WO-1:x:2", "WO-1:0:2"} {
		if _, err := ParseOrders(bad); err == nil {
			t.Errorf("ParseOrders(%q): no error", bad)
		}
	}
}
