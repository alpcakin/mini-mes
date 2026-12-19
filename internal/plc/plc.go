// Package plc imitates the five stations of the line. Each station runs in
// its own goroutine, so the stations work at the same time like on a real
// line. Channels between the goroutines are the conveyors.
package plc

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	mrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/line"
	"github.com/alpcakin/mini-mes/internal/store"
)

// Config sets how the simulated line behaves.
type Config struct {
	// FaultRate is the chance of a fault in one operation, from 0 to 1.
	FaultRate float64
	// BadLotRate is the chance that an operator scans a blocked cell lot.
	// The MES rejects it, and the operator scans a good lot.
	BadLotRate float64
	// StopRate is the chance that a station stops after an operation.
	StopRate float64
	// Speed makes the line faster: 10 means ten times faster than real time.
	Speed float64
	// LotSize is the number of modules for each cell lot.
	LotSize int
}

// Publisher sends an event to the MES. It returns after the broker has it.
type Publisher func(context.Context, event.Event) error

// Line is the simulated line.
type Line struct {
	cfg   Config
	pub   Publisher
	runID string
	n     atomic.Int64

	mu     sync.Mutex
	faults map[string]int // by serial number
}

// New returns a line. Serial numbers contain a random run ID, so that a
// restarted simulator does not use the same serial numbers again.
func New(cfg Config, pub Publisher) *Line {
	if cfg.Speed <= 0 {
		cfg.Speed = 1
	}
	if cfg.LotSize <= 0 {
		cfg.LotSize = 20
	}
	b := make([]byte, 3)
	rand.Read(b) //nolint:errcheck // Never fails.
	return &Line{cfg: cfg, pub: pub, runID: hex.EncodeToString(b), faults: make(map[string]int)}
}

// Run builds packs for the work order until the given number of packs passed
// the final test, or until ctx is cancelled.
func (l *Line) Run(parent context.Context, wo store.WorkOrder, packs int) error {
	ctx, done := context.WithCancel(parent)
	defer done()
	g, ctx := errgroup.WithContext(ctx)

	newModules := make(chan string)
	toAssembly := make(chan string, 1)
	toWelding := make(chan string, 1)
	modules := make(chan string, 100) // Welded modules wait here for a pack.
	toTest := make(chan string, 1)

	g.Go(func() error {
		for {
			serial := fmt.Sprintf("M-%s-%05d", l.runID, l.n.Add(1))
			if !send(ctx, newModules, serial) {
				return nil
			}
		}
	})
	g.Go(l.stage(ctx, wo.ID, event.StationCellInspection, newModules, toAssembly, l.scanLot))
	g.Go(l.stage(ctx, wo.ID, event.StationModuleAssembly, toAssembly, toWelding, nil))
	g.Go(l.stage(ctx, wo.ID, event.StationWelding, toWelding, modules, nil))
	g.Go(func() error {
		for {
			parts := make([]string, 0, wo.ModulesPerPack)
			for len(parts) < wo.ModulesPerPack {
				m, ok := recv(ctx, modules)
				if !ok {
					return nil
				}
				parts = append(parts, m)
			}
			serial := fmt.Sprintf("P-%s-%05d", l.runID, l.n.Add(1))
			install := func(ctx context.Context, e event.Event) error {
				for _, m := range parts {
					e := e
					e.Type, e.PartSerial = event.TypePartInstalled, m
					if err := l.publish(ctx, e); err != nil {
						return err
					}
				}
				return nil
			}
			ok, err := l.operate(ctx, wo.ID, event.StationPackAssembly, serial, install)
			if err != nil {
				return stopped(ctx, err)
			}
			if ok && !send(ctx, toTest, serial) {
				return nil
			}
		}
	})
	g.Go(func() error {
		finished := 0
		for finished < packs {
			serial, ok := recv(ctx, toTest)
			if !ok {
				return nil
			}
			ok, err := l.operate(ctx, wo.ID, event.StationFinalTest, serial, nil)
			if err != nil {
				return stopped(ctx, err)
			}
			if ok {
				finished++
			}
		}
		done() // Enough packs: stop the other stations.
		return nil
	})
	if err := g.Wait(); err != nil {
		return err
	}
	return parent.Err() // nil when enough packs are finished
}

// before runs after the "started" event of the first try, for example to
// install parts. e is a template with the product fields filled in.
type before func(ctx context.Context, e event.Event) error

// stage is one station: it takes products from in, works on them and puts
// the good ones on out. A scrap product leaves the line.
func (l *Line) stage(ctx context.Context, wo, station string, in <-chan string, out chan<- string, b before) func() error {
	return func() error {
		for {
			serial, ok := recv(ctx, in)
			if !ok {
				return nil
			}
			ok, err := l.operate(ctx, wo, station, serial, b)
			if err != nil {
				return stopped(ctx, err)
			}
			if ok && !send(ctx, out, serial) {
				return nil
			}
		}
	}
}

// scanLot installs the cell lot of a module. Sometimes the operator scans a
// blocked lot first.
func (l *Line) scanLot(ctx context.Context, e event.Event) error {
	e.Type = event.TypePartInstalled
	n := l.n.Load()
	if mrand.Float64() < l.cfg.BadLotRate {
		e.Lot = fmt.Sprintf("BAD-%s-%d", l.runID, n)
		if err := l.publish(ctx, e); err != nil {
			return err
		}
	}
	e.Lot = fmt.Sprintf("LOT-%s-%03d", l.runID, n/int64(l.cfg.LotSize))
	return l.publish(ctx, e)
}

// addFault counts a fault of a product and returns its number of faults.
// The rule counts the faults of a product at all stations together.
func (l *Line) addFault(serial string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.faults[serial]++
	return l.faults[serial]
}

// operate runs one operation. After the first fault of a product the
// operation runs again (rework). It returns false if the product became scrap.
func (l *Line) operate(ctx context.Context, wo, station, serial string, b before) (bool, error) {
	tmpl := event.Event{WorkOrderID: wo, Station: station, Serial: serial}
	for try := 1; ; try++ {
		if err := l.publish(ctx, with(tmpl, event.TypeStarted)); err != nil {
			return false, err
		}
		if try == 1 && b != nil {
			if err := b(ctx, tmpl); err != nil {
				return false, err
			}
		}
		// A real cycle is 5 to 40 percent longer than the ideal cycle.
		cycle := time.Duration(float64(line.IdealCycle[station]) * (1.05 + 0.35*mrand.Float64()) / l.cfg.Speed)
		if err := sleep(ctx, cycle); err != nil {
			return false, err
		}
		if mrand.Float64() < l.cfg.FaultRate {
			f := with(tmpl, event.TypeFault)
			f.FaultCode = fmt.Sprintf("%s-E%d", station, 1+mrand.IntN(3))
			if err := l.publish(ctx, f); err != nil {
				return false, err
			}
			if l.addFault(serial) >= line.MaxFaults {
				return false, nil // Scrap.
			}
			continue // Rework: the same operation again.
		}
		f := with(tmpl, event.TypeFinished)
		f.CycleMS = cycle.Milliseconds()
		if err := l.publish(ctx, f); err != nil {
			return false, err
		}
		return true, l.maybeStop(ctx, station)
	}
}

// maybeStop stops the station for a while, for example for a jam.
func (l *Line) maybeStop(ctx context.Context, station string) error {
	if mrand.Float64() >= l.cfg.StopRate {
		return nil
	}
	tmpl := event.Event{Station: station}
	if err := l.publish(ctx, with(tmpl, event.TypeStationStopped)); err != nil {
		return err
	}
	down := time.Duration(float64(10*time.Second+time.Duration(mrand.IntN(20))*time.Second) / l.cfg.Speed)
	if err := sleep(ctx, down); err != nil {
		return err
	}
	return l.publish(ctx, with(tmpl, event.TypeStationRunning))
}

func (l *Line) publish(ctx context.Context, e event.Event) error {
	e.ID = newID()
	e.OccurredAt = time.Now().UTC()
	return l.pub(ctx, e)
}

func with(tmpl event.Event, typ string) event.Event {
	tmpl.Type = typ
	return tmpl
}

// stopped hides the error that a cancelled ctx causes.
func stopped(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return nil
	}
	return err
}

func send(ctx context.Context, ch chan<- string, v string) bool {
	select {
	case ch <- v:
		return true
	case <-ctx.Done():
		return false
	}
}

func recv(ctx context.Context, ch <-chan string) (string, bool) {
	select {
	case v := <-ch:
		return v, true
	case <-ctx.Done():
		return "", false
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func newID() string {
	b := make([]byte, 16)
	rand.Read(b) //nolint:errcheck // Never fails.
	return hex.EncodeToString(b)
}
