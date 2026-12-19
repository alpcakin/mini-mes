package line

import (
	"errors"
	"testing"

	"github.com/alpcakin/mini-mes/internal/event"
)

var recipe = Recipe{ModulesPerPack: 2}

func ev(typ, station string) event.Event {
	return event.Event{Type: typ, Station: station, WorkOrderID: "WO-1", Serial: "X-1"}
}

func lot(l string) event.Event {
	e := ev(event.TypePartInstalled, event.StationCellInspection)
	e.Lot = l
	return e
}

func module(serial string) event.Event {
	e := ev(event.TypePartInstalled, event.StationPackAssembly)
	e.PartSerial = serial
	return e
}

// run applies the events in order and stops at the first error.
func run(t *testing.T, part *Part, events ...event.Event) (*Product, error) {
	t.Helper()
	var p *Product
	for _, e := range events {
		n, err := Next(p, e, recipe, part)
		if err != nil {
			return p, err
		}
		p = &n
	}
	return p, nil
}

func TestModuleRoute(t *testing.T) {
	p, err := run(t, nil,
		ev(event.TypeStarted, event.StationCellInspection),
		lot("L-1"),
		ev(event.TypeFinished, event.StationCellInspection),
		ev(event.TypeStarted, event.StationModuleAssembly),
		ev(event.TypeFinished, event.StationModuleAssembly),
		ev(event.TypeStarted, event.StationWelding),
		ev(event.TypeFinished, event.StationWelding),
	)
	if err != nil {
		t.Fatal(err)
	}
	if p.Kind != KindModule || p.State != StateFinished || p.Lot != "L-1" {
		t.Fatalf("got %+v", *p)
	}
}

func TestPackRoute(t *testing.T) {
	m := &Part{Product: Product{Kind: KindModule, WorkOrderID: "WO-1", State: StateFinished}}
	p, err := run(t, m,
		ev(event.TypeStarted, event.StationPackAssembly),
		module("M-1"),
		module("M-2"),
		ev(event.TypeFinished, event.StationPackAssembly),
		ev(event.TypeStarted, event.StationFinalTest),
		ev(event.TypeFinished, event.StationFinalTest),
	)
	if err != nil {
		t.Fatal(err)
	}
	if p.Kind != KindPack || p.State != StateFinished || p.Modules != 2 {
		t.Fatalf("got %+v", *p)
	}
}

func TestReworkAndScrap(t *testing.T) {
	fault := ev(event.TypeFault, event.StationModuleAssembly)
	fault.FaultCode = "F-1"
	begin := []event.Event{
		ev(event.TypeStarted, event.StationCellInspection), lot("L-1"),
		ev(event.TypeFinished, event.StationCellInspection),
		ev(event.TypeStarted, event.StationModuleAssembly), fault,
	}

	p, err := run(t, nil, begin...)
	if err != nil || p.State != StateRework {
		t.Fatalf("after one fault: %+v, %v; want rework", p, err)
	}

	// Rework repeats the same station and then the product goes on.
	p, err = run(t, nil, append(begin,
		ev(event.TypeStarted, event.StationModuleAssembly),
		ev(event.TypeFinished, event.StationModuleAssembly),
		ev(event.TypeStarted, event.StationWelding))...)
	if err != nil || p.State != StateOnLine || p.Station != event.StationWelding {
		t.Fatalf("after rework: %+v, %v", p, err)
	}

	p, err = run(t, nil, append(begin, ev(event.TypeStarted, event.StationModuleAssembly), fault)...)
	if err != nil || p.State != StateScrap {
		t.Fatalf("after two faults: %+v, %v; want scrap", p, err)
	}
}

func TestRejected(t *testing.T) {
	inPack := &Part{Product: Product{Kind: KindModule, WorkOrderID: "WO-1", State: StateFinished}, InPack: "P-9"}
	notFinished := &Part{Product: Product{Kind: KindModule, WorkOrderID: "WO-1", State: StateOnLine}}
	otherOrder := &Part{Product: Product{Kind: KindModule, WorkOrderID: "WO-2", State: StateFinished}}
	fault := ev(event.TypeFault, event.StationCellInspection)
	fault.FaultCode = "F-1"
	startCell := ev(event.TypeStarted, event.StationCellInspection)
	startPack := ev(event.TypeStarted, event.StationPackAssembly)
	otherWO := ev(event.TypeStarted, event.StationModuleAssembly)
	otherWO.WorkOrderID = "WO-2"

	tests := []struct {
		name   string
		part   *Part
		events []event.Event
	}{
		{"unknown product does not start", nil, []event.Event{ev(event.TypeFinished, event.StationWelding)}},
		{"new product at a middle station", nil, []event.Event{ev(event.TypeStarted, event.StationWelding)}},
		{"station skipped", nil, []event.Event{startCell, lot("L"), ev(event.TypeFinished, event.StationCellInspection), ev(event.TypeStarted, event.StationWelding)}},
		{"station goes back", nil, []event.Event{startCell, lot("L"), ev(event.TypeFinished, event.StationCellInspection), ev(event.TypeStarted, event.StationCellInspection)}},
		{"started twice", nil, []event.Event{startCell, startCell}},
		{"finished at another station", nil, []event.Event{startCell, ev(event.TypeFinished, event.StationModuleAssembly)}},
		{"module without lot", nil, []event.Event{startCell, ev(event.TypeFinished, event.StationCellInspection)}},
		{"second lot", nil, []event.Event{startCell, lot("L"), lot("L2")}},
		{"rework at another station", nil, []event.Event{startCell, lot("L"), fault, ev(event.TypeStarted, event.StationModuleAssembly)}},
		{"event after finished", nil, []event.Event{startPack, module("M"), module("M"), ev(event.TypeFinished, event.StationPackAssembly),
			ev(event.TypeStarted, event.StationFinalTest), ev(event.TypeFinished, event.StationFinalTest), ev(event.TypeStarted, event.StationFinalTest)}},
		{"other work order", nil, []event.Event{startCell, lot("L"), ev(event.TypeFinished, event.StationCellInspection), otherWO}},
		{"unknown module", nil, []event.Event{startPack, module("M")}},
		{"module already in a pack", inPack, []event.Event{startPack, module("M")}},
		{"module not finished", notFinished, []event.Event{startPack, module("M")}},
		{"module of another order", otherOrder, []event.Event{startPack, module("M")}},
		{"too many modules", &Part{Product: Product{Kind: KindModule, WorkOrderID: "WO-1", State: StateFinished}}, []event.Event{startPack, module("A"), module("B"), module("C")}},
		{"pack with too few modules", nil, []event.Event{startPack, ev(event.TypeFinished, event.StationPackAssembly)}},
		{"lot into a pack", nil, []event.Event{startPack, lot("L")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := run(t, tt.part, tt.events...); !errors.Is(err, ErrRule) {
				t.Fatalf("error = %v, want ErrRule", err)
			}
		})
	}
}
