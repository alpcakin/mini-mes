// Package line holds the rules of the assembly line. The rules do not use the
// database, so they are easy to test: the store loads a product, asks Next for
// its new state and saves the result.
package line

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/alpcakin/mini-mes/internal/event"
)

// ErrRule means that an event breaks a rule of the line.
var ErrRule = errors.New("rule broken")

// Product kinds.
const (
	KindModule = "module"
	KindPack   = "pack"
)

// Product states.
const (
	StateOnLine   = "on_line"
	StateRework   = "rework"
	StateFinished = "finished"
	StateScrap    = "scrap"
)

// Phases of the operation at the current station.
const (
	PhaseStarted = "started"
	PhaseDone    = "done"
)

// MaxFaults is the number of faults that makes a product scrap.
// The first fault sends the product to rework once.
const MaxFaults = 2

// Routes gives the stations of each product kind, in order.
var Routes = map[string][]string{
	KindModule: {event.StationCellInspection, event.StationModuleAssembly, event.StationWelding},
	KindPack:   {event.StationPackAssembly, event.StationFinalTest},
}

// IdealCycle is the planned duration of one operation at each station.
// OEE compares the real output with this value.
var IdealCycle = map[string]time.Duration{
	event.StationCellInspection: 2 * time.Second,
	event.StationModuleAssembly: 4 * time.Second,
	event.StationWelding:        3 * time.Second,
	event.StationPackAssembly:   5 * time.Second,
	event.StationFinalTest:      3 * time.Second,
}

// Product is the current state of one module or pack.
type Product struct {
	Serial      string
	WorkOrderID string
	Kind        string
	// Station is the station of the last operation.
	Station string
	// Phase tells if the operation at Station is still running.
	Phase  string
	State  string
	Faults int
	// Lot is the cell lot inside a module.
	Lot string
	// Modules is the number of modules inside a pack.
	Modules int
}

// Recipe tells how to build the products of a work order.
type Recipe struct {
	ModulesPerPack int
}

// Part is a module that an event installs into a pack.
type Part struct {
	Product
	// InPack is the pack that already contains the module, or "".
	InPack string
}

// Next returns the product after the event. p is nil for a new product.
// part is the installed module for a part_installed event with a part serial,
// or nil if the module is unknown. An error wraps ErrRule.
func Next(p *Product, e event.Event, r Recipe, part *Part) (Product, error) {
	if p == nil {
		return start(e)
	}
	n := *p
	switch n.State {
	case StateFinished, StateScrap:
		return n, broken("product %s is %s", n.Serial, n.State)
	}
	if e.WorkOrderID != n.WorkOrderID {
		return n, broken("product %s belongs to work order %s", n.Serial, n.WorkOrderID)
	}

	if e.Type == event.TypeStarted {
		return n, n.restart(e.Station)
	}

	// The other events need a running operation at the same station.
	if n.Phase != PhaseStarted || n.Station != e.Station {
		return n, broken("product %s has no running operation at %s", n.Serial, e.Station)
	}
	switch e.Type {
	case event.TypePartInstalled:
		return n, n.install(e, r, part)
	case event.TypeFinished:
		return n, n.finish(r)
	case event.TypeFault:
		n.Phase = PhaseDone
		n.Faults++
		n.State = StateRework
		if n.Faults >= MaxFaults {
			n.State = StateScrap
		}
		return n, nil
	}
	return n, broken("unknown event type %q", e.Type)
}

// start creates a product. Its first event must be "started" at the first
// station of a route. That station also tells the kind of product.
func start(e event.Event) (Product, error) {
	if e.Type != event.TypeStarted {
		return Product{}, broken("unknown product %s", e.Serial)
	}
	for kind, route := range Routes {
		if route[0] == e.Station {
			return Product{
				Serial: e.Serial, WorkOrderID: e.WorkOrderID, Kind: kind,
				Station: e.Station, Phase: PhaseStarted, State: StateOnLine,
			}, nil
		}
	}
	return Product{}, broken("a new product cannot start at %s", e.Station)
}

func (n *Product) restart(station string) error {
	if n.Phase != PhaseDone {
		return broken("product %s is still in operation at %s", n.Serial, n.Station)
	}
	if n.State == StateRework {
		// Rework repeats the operation that failed.
		if station != n.Station {
			return broken("product %s must be reworked at %s", n.Serial, n.Station)
		}
		n.State = StateOnLine
		n.Phase = PhaseStarted
		return nil
	}
	route := Routes[n.Kind]
	i := slices.Index(route, n.Station)
	if i+1 >= len(route) || route[i+1] != station {
		return broken("product %s cannot go from %s to %s", n.Serial, n.Station, station)
	}
	n.Station = station
	n.Phase = PhaseStarted
	return nil
}

func (n *Product) install(e event.Event, r Recipe, part *Part) error {
	if e.Lot != "" {
		if n.Kind != KindModule || e.Station != event.StationCellInspection {
			return broken("a cell lot goes into a module at %s", event.StationCellInspection)
		}
		if n.Lot != "" {
			return broken("module %s already has lot %s", n.Serial, n.Lot)
		}
		n.Lot = e.Lot
		return nil
	}

	if n.Kind != KindPack || e.Station != event.StationPackAssembly {
		return broken("a module goes into a pack at %s", event.StationPackAssembly)
	}
	switch {
	case part == nil:
		return broken("unknown module %s", e.PartSerial)
	case part.Kind != KindModule:
		return broken("%s is not a module", e.PartSerial)
	case part.WorkOrderID != n.WorkOrderID:
		return broken("module %s belongs to work order %s", e.PartSerial, part.WorkOrderID)
	case part.State != StateFinished:
		return broken("module %s is %s, not finished", e.PartSerial, part.State)
	case part.InPack != "":
		return broken("module %s is already in pack %s", e.PartSerial, part.InPack)
	case n.Modules >= r.ModulesPerPack:
		return broken("pack %s already has %d modules", n.Serial, n.Modules)
	}
	n.Modules++
	return nil
}

func (n *Product) finish(r Recipe) error {
	switch {
	case n.Station == event.StationCellInspection && n.Lot == "":
		return broken("module %s has no cell lot", n.Serial)
	case n.Station == event.StationPackAssembly && n.Modules != r.ModulesPerPack:
		return broken("pack %s has %d modules, the recipe needs %d", n.Serial, n.Modules, r.ModulesPerPack)
	}
	n.Phase = PhaseDone
	route := Routes[n.Kind]
	if n.Station == route[len(route)-1] {
		n.State = StateFinished
	}
	return nil
}

func broken(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrRule, fmt.Sprintf(format, args...))
}
