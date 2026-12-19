package plc

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/line"
	"github.com/alpcakin/mini-mes/internal/store"
)

// checker applies each event to the line rules, like the MES does.
type checker struct {
	mu       sync.Mutex
	products map[string]*line.Product
	inPack   map[string]string
	badLots  int
	stops    int
	errs     []error
}

func (c *checker) publish(_ context.Context, e event.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e.IsStationEvent() {
		if e.Type == event.TypeStationStopped {
			c.stops++
		}
		return nil
	}
	var part *line.Part
	if e.PartSerial != "" {
		if p := c.products[e.PartSerial]; p != nil {
			part = &line.Part{Product: *p, InPack: c.inPack[e.PartSerial]}
		}
	}
	next, err := line.Next(c.products[e.Serial], e, line.Recipe{ModulesPerPack: 2}, part)
	if err != nil {
		if strings.HasPrefix(e.Lot, "BAD-") {
			c.badLots++ // The WMS rejects it; the rules alone do not.
			return nil
		}
		c.errs = append(c.errs, err)
		return nil
	}
	if strings.HasPrefix(e.Lot, "BAD-") {
		c.badLots++
		return nil // The MES rejects a blocked lot.
	}
	if part != nil {
		c.inPack[e.PartSerial] = e.Serial
	}
	c.products[e.Serial] = &next
	return nil
}

func TestRunFollowsTheRules(t *testing.T) {
	c := &checker{products: map[string]*line.Product{}, inPack: map[string]string{}}
	l := New(Config{FaultRate: 0.2, BadLotRate: 0.2, StopRate: 0.05, Speed: 2000, LotSize: 3}, c.publish)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := l.Run(ctx, store.WorkOrder{ID: "WO-1", Quantity: 30, ModulesPerPack: 2}, 30); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(c.errs) > 0 {
		t.Fatalf("%d events broke the rules, first: %v", len(c.errs), c.errs[0])
	}
	finished, scrap := 0, 0
	for _, p := range c.products {
		if p.Kind == line.KindPack && p.State == line.StateFinished {
			finished++
		}
		if p.State == line.StateScrap {
			scrap++
		}
	}
	if finished != 30 {
		t.Fatalf("finished packs = %d, want 30", finished)
	}
	if scrap == 0 || c.badLots == 0 || c.stops == 0 {
		t.Fatalf("expected some scrap, blocked lots and stops: %d, %d, %d", scrap, c.badLots, c.stops)
	}
}

func TestRunStopsWithContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	l := New(Config{Speed: 1}, func(context.Context, event.Event) error { return nil })
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()
	if err := l.Run(ctx, store.WorkOrder{ID: "WO-1", ModulesPerPack: 2}, 5); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v, want context.Canceled", err)
	}
}
