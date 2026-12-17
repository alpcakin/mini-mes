package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/alpcakin/mini-mes/internal/event"
)

// openTestStore starts a real PostgreSQL in Docker.
func openTestStore(t *testing.T) *Store {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Docker")
	}
	ctx := context.Background()
	container, err := postgres.Run(ctx, "postgres:18-alpine", postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, container)
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	url, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}

	// Two processors can start at the same time.
	var wg sync.WaitGroup
	stores := make([]*Store, 2)
	errs := make([]error, 2)
	for i := range stores {
		wg.Go(func() { stores[i], errs[i] = Open(ctx, url) })
	}
	wg.Wait()
	for i := range stores {
		if errs[i] != nil {
			t.Fatalf("Open() error = %v", errs[i])
		}
		t.Cleanup(stores[i].Close)
	}
	return stores[0]
}

func newEvent(id, workOrder, station, serial string, minute int) event.Event {
	return event.Event{
		ID: id, Type: event.TypeFinished, WorkOrderID: workOrder, Station: station, Serial: serial,
		OccurredAt: time.Date(2026, 12, 16, 10, minute, 0, 0, time.UTC),
	}
}

func TestApply(t *testing.T) {
	s := openTestStore(t)
	unknownType := newEvent("e7", "WO-1", "welding", "M-3", 6)
	unknownType.Type = "exploded"

	// The steps use the same database, one after the other.
	steps := []struct {
		name         string
		event        event.Event
		wantApplied  bool
		wantRejected bool
		wantStation  string // of product M-1, after the step
		wantState    string
	}{
		{"new product", newEvent("e1", "WO-1", "welding", "M-1", 0), true, false, "welding", "on_line"},
		{"next station", newEvent("e2", "WO-1", "pack_assembly", "M-1", 1), true, false, "pack_assembly", "on_line"},
		{"repeated event changes nothing", newEvent("e1", "WO-1", "welding", "M-1", 0), false, false, "pack_assembly", "on_line"},
		{"last station", newEvent("e3", "WO-1", event.StationFinalTest, "M-1", 2), true, false, "final_test", "finished"},
		{"product of another work order", newEvent("e4", "WO-2", "welding", "M-1", 3), false, true, "final_test", "finished"},
		{"value that PostgreSQL cannot store", newEvent("e5", "WO-1", "welding", "M-\x00", 4), false, true, "final_test", "finished"},
		{"unknown type", unknownType, false, true, "final_test", "finished"},
	}
	ctx := context.Background()
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			applied, err := s.Apply(ctx, st.event)
			if st.wantRejected != errors.Is(err, ErrRejected) || (err != nil && !st.wantRejected) {
				t.Fatalf("Apply() error = %v, wantRejected = %v", err, st.wantRejected)
			}
			if applied != st.wantApplied {
				t.Fatalf("Apply() = %v, want %v", applied, st.wantApplied)
			}
			var station, state string
			if err := s.pool.QueryRow(ctx, `SELECT station, state FROM products WHERE serial = 'M-1'`).Scan(&station, &state); err != nil {
				t.Fatal(err)
			}
			if station != st.wantStation || state != st.wantState {
				t.Fatalf("product is %s at %s, want %s at %s", state, station, st.wantState, st.wantStation)
			}
		})
	}

	// Rejected events must leave nothing behind.
	var orders, products, events int
	err := s.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM work_orders), (SELECT count(*) FROM products), (SELECT count(*) FROM events)`).
		Scan(&orders, &products, &events)
	if err != nil {
		t.Fatal(err)
	}
	if orders != 1 || products != 1 || events != 3 {
		t.Fatalf("found %d orders, %d products, %d events; want 1, 1, 3", orders, products, events)
	}
}
