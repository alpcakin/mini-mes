package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/line"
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

var t0 = time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

// seq makes events with new IDs and times that go up.
type seq struct{ n int }

func (q *seq) ev(typ, station, serial string) event.Event {
	q.n++
	return event.Event{
		ID: fmt.Sprintf("e%d", q.n), Type: typ, WorkOrderID: "WO-1", Station: station, Serial: serial,
		OccurredAt: t0.Add(time.Duration(q.n) * time.Second), CycleMS: 1000,
	}
}

// module returns the events that build a finished module.
func (q *seq) module(serial, lot string) []event.Event {
	l := q.ev(event.TypePartInstalled, event.StationCellInspection, serial)
	l.Lot = lot
	return []event.Event{
		q.ev(event.TypeStarted, event.StationCellInspection, serial), l,
		q.ev(event.TypeFinished, event.StationCellInspection, serial),
		q.ev(event.TypeStarted, event.StationModuleAssembly, serial),
		q.ev(event.TypeFinished, event.StationModuleAssembly, serial),
		q.ev(event.TypeStarted, event.StationWelding, serial),
		q.ev(event.TypeFinished, event.StationWelding, serial),
	}
}

func (q *seq) install(pack, module string) event.Event {
	e := q.ev(event.TypePartInstalled, event.StationPackAssembly, pack)
	e.PartSerial = module
	return e
}

func mustApply(t *testing.T, s *Store, events ...event.Event) {
	t.Helper()
	for _, e := range events {
		if _, err := s.Apply(context.Background(), e, nil); err != nil {
			t.Fatalf("Apply(%s %s %s) error = %v", e.Type, e.Station, e.Serial, err)
		}
	}
}

func TestApply(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	var q seq

	unknownOrder := q.ev(event.TypeStarted, event.StationCellInspection, "M-9")
	unknownOrder.WorkOrderID = "WO-404"
	if _, err := s.Apply(ctx, unknownOrder, nil); !errors.Is(err, ErrRejected) {
		t.Fatalf("event of an unknown work order: error = %v, want ErrRejected", err)
	}

	if created, err := s.PutWorkOrder(ctx, WorkOrder{ID: "WO-1", Quantity: 1, ModulesPerPack: 2}); err != nil || !created {
		t.Fatalf("PutWorkOrder() = %v, %v", created, err)
	}
	if created, err := s.PutWorkOrder(ctx, WorkOrder{ID: "WO-1", Quantity: 1, ModulesPerPack: 2}); err != nil || created {
		t.Fatalf("same work order again = %v, %v; want false, nil", created, err)
	}
	if _, err := s.PutWorkOrder(ctx, WorkOrder{ID: "WO-1", Quantity: 5, ModulesPerPack: 2}); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed work order: error = %v, want ErrConflict", err)
	}

	first := q.module("M-1", "LOT-A")
	mustApply(t, s, first...)
	mustApply(t, s, q.module("M-2", "LOT-B")...)

	// A repeated event counts once, also when it is older than the product state.
	if applied, err := s.Apply(ctx, first[0], nil); err != nil || applied {
		t.Fatalf("repeated event: Apply() = %v, %v; want false, nil", applied, err)
	}
	// The check runs only for a new event, and its rule error rejects the event.
	blocked := func(context.Context, event.Event) error { return fmt.Errorf("%w: lot is blocked", line.ErrRule) }
	if applied, err := s.Apply(ctx, first[1], blocked); err != nil || applied {
		t.Fatalf("repeated event with a check: Apply() = %v, %v; want false, nil", applied, err)
	}
	if _, err := s.Apply(ctx, q.ev(event.TypeStarted, event.StationCellInspection, "M-5"), blocked); !errors.Is(err, ErrRejected) {
		t.Fatalf("check failed: error = %v, want ErrRejected", err)
	}
	// A skipped station is rejected and leaves nothing behind.
	if _, err := s.Apply(ctx, q.ev(event.TypeStarted, event.StationWelding, "M-3"), nil); !errors.Is(err, ErrRejected) {
		t.Fatalf("skipped station: error = %v, want ErrRejected", err)
	}
	bad := q.ev(event.TypeStarted, event.StationCellInspection, "M-\x00")
	if _, err := s.Apply(ctx, bad, nil); !errors.Is(err, ErrRejected) {
		t.Fatalf("value that PostgreSQL cannot store: error = %v, want ErrRejected", err)
	}

	fault := q.ev(event.TypeFault, event.StationFinalTest, "P-1")
	fault.FaultCode = "T-7"
	mustApply(t, s,
		q.ev(event.TypeStarted, event.StationPackAssembly, "P-1"),
		q.install("P-1", "M-1"), q.install("P-1", "M-2"),
		q.ev(event.TypeFinished, event.StationPackAssembly, "P-1"),
		q.ev(event.TypeStarted, event.StationFinalTest, "P-1"), fault,
		q.ev(event.TypeStarted, event.StationFinalTest, "P-1"),
		q.ev(event.TypeFinished, event.StationFinalTest, "P-1"),
	)
	// A module goes into one pack only.
	mustApply(t, s, q.ev(event.TypeStarted, event.StationPackAssembly, "P-2"))
	if _, err := s.Apply(ctx, q.install("P-2", "M-1"), nil); !errors.Is(err, ErrRejected) {
		t.Fatalf("module in a second pack: error = %v, want ErrRejected", err)
	}

	h, err := s.Product(ctx, "P-1")
	if err != nil {
		t.Fatal(err)
	}
	if h.State != "finished" || h.Faults != 1 || len(h.Modules) != 2 || h.Modules[0].Lot != "LOT-A" || len(h.Events) != 8 {
		t.Fatalf("history of P-1 = %+v", h)
	}
	if h, err := s.Product(ctx, "M-1"); err != nil || h.Pack != "P-1" {
		t.Fatalf("history of M-1 = %+v, %v", h, err)
	}
	if _, err := s.Product(ctx, "nothing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown product: error = %v", err)
	}

	packs, err := s.RecentProducts(ctx, line.KindPack, 10)
	if err != nil || len(packs) != 2 || packs[0].Serial != "P-2" || packs[1].Serial != "P-1" || packs[1].State != "finished" {
		t.Fatalf("RecentProducts(pack) = %+v, %v", packs, err)
	}
	if all, err := s.RecentProducts(ctx, "", 3); err != nil || len(all) != 3 {
		t.Fatalf("RecentProducts(all, 3) = %+v, %v", all, err)
	}

	items, err := s.Recall(ctx, "LOT-B")
	if err != nil || len(items) != 1 || items[0].Pack != "P-1" || items[0].Module != "M-2" {
		t.Fatalf("Recall() = %+v, %v", items, err)
	}

	p, err := s.WorkOrderProgress(ctx, "WO-1")
	if err != nil || p.Finished != 1 || p.OnLine != 1 || !p.Done {
		t.Fatalf("WorkOrderProgress() = %+v, %v", p, err)
	}

	// The finished pack waits in the outbox until the order system accepts it.
	var got []Report
	fail := func(context.Context, Report) error { return errors.New("order system is down") }
	if n, err := s.SendReports(ctx, 10, fail); err != nil || n != 0 {
		t.Fatalf("SendReports() with an error = %d, %v", n, err)
	}
	accept := func(_ context.Context, r Report) error { got = append(got, r); return nil }
	if n, err := s.SendReports(ctx, 10, accept); err != nil || n != 1 || got[0].Serial != "P-1" || got[0].Result != "finished" {
		t.Fatalf("SendReports() = %d, %v, %+v", n, err, got)
	}
	if n, err := s.SendReports(ctx, 10, accept); err != nil || n != 0 {
		t.Fatalf("second SendReports() = %d, %v; want nothing to send", n, err)
	}
}

func TestStations(t *testing.T) {
	s := openTestStore(t)
	ctx := context.Background()
	if _, err := s.PutWorkOrder(ctx, WorkOrder{ID: "WO-1", Quantity: 1, ModulesPerPack: 1}); err != nil {
		t.Fatal(err)
	}
	var q seq
	mustApply(t, s, q.module("M-1", "LOT-A")...)
	stop := q.ev(event.TypeStationStopped, event.StationWelding, "")
	stop.WorkOrderID = ""
	mustApply(t, s, stop)

	list, err := s.Stations(ctx, t0, t0.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != len(event.Stations) {
		t.Fatalf("got %d stations", len(list))
	}
	w := list[2]
	if w.Station != event.StationWelding || w.Running || w.Output != 1 || w.AvgCycleMS != 1000 || w.IdealCycleMS != 3000 || w.DowntimeS <= 0 {
		t.Fatalf("welding = %+v", w)
	}
}
