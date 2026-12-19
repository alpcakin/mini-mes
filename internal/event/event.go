// Package event defines the message that stations send to the MES.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Event is one thing that happened at a station,
// for example "welding finished, module M-17".
type Event struct {
	ID          string    `json:"event_id"`
	Type        string    `json:"type"`
	WorkOrderID string    `json:"work_order_id,omitempty"`
	Station     string    `json:"station"`
	Serial      string    `json:"serial,omitempty"`
	OccurredAt  time.Time `json:"occurred_at"`

	// CycleMS is the duration of the operation, for a "finished" event.
	CycleMS int64 `json:"cycle_ms,omitempty"`
	// FaultCode tells what went wrong, for a "fault" event.
	FaultCode string `json:"fault_code,omitempty"`
	// Lot is the cell lot that went into a module, for a "part_installed" event.
	Lot string `json:"lot,omitempty"`
	// PartSerial is the module that went into a pack, for a "part_installed" event.
	PartSerial string `json:"part_serial,omitempty"`
}

// KafkaTopic is the Kafka topic that holds all station events.
const KafkaTopic = "station-events"

// DeadLetterTopic holds the events that the processor rejected.
// An operator can read them, correct the cause and send them again.
const DeadLetterTopic = "station-events-dlq"

// The stations of the line, in order.
const (
	StationCellInspection = "cell_inspection"
	StationModuleAssembly = "module_assembly"
	StationWelding        = "welding"
	StationPackAssembly   = "pack_assembly"
	StationFinalTest      = "final_test"
)

// Stations lists all stations in line order.
var Stations = []string{StationCellInspection, StationModuleAssembly, StationWelding, StationPackAssembly, StationFinalTest}

// Event types for a product.
const (
	// TypeStarted means that a product arrived and the operation started.
	TypeStarted = "started"
	// TypeFinished means that the station finished its work on a product.
	TypeFinished = "finished"
	// TypeFault means that the operation failed. The product goes to rework.
	TypeFault = "fault"
	// TypePartInstalled means that a cell lot or a module went into the product.
	TypePartInstalled = "part_installed"
)

// Event types for a station. They have no product and no work order.
const (
	TypeStationStopped = "station_stopped"
	TypeStationRunning = "station_running"
)

// IsStationEvent reports whether the event is about the station itself.
func (e Event) IsStationEvent() bool {
	return e.Type == TypeStationStopped || e.Type == TypeStationRunning
}

// Key is the Kafka key of the event. Kafka keeps the order of the events
// that have the same key, so all events of one work order stay in order.
func (e Event) Key() string {
	if e.IsStationEvent() {
		return "station:" + e.Station
	}
	return e.WorkOrderID
}

// Parse turns JSON into an Event. It returns an error if the JSON is broken
// or if a field that the event type needs is empty.
func Parse(data []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if err := e.validate(); err != nil {
		return Event{}, err
	}
	return e, nil
}

func (e Event) validate() error {
	if e.ID == "" || e.Type == "" || e.Station == "" || e.OccurredAt.IsZero() {
		return errors.New("event has an empty required field")
	}
	if !slices.Contains(Stations, e.Station) {
		return fmt.Errorf("unknown station %q", e.Station)
	}
	if e.IsStationEvent() {
		return nil
	}
	if e.WorkOrderID == "" || e.Serial == "" {
		return errors.New("event has an empty required field")
	}
	switch e.Type {
	case TypeStarted:
	case TypeFinished:
		if e.CycleMS < 0 {
			return errors.New("cycle time is negative")
		}
	case TypeFault:
		if e.FaultCode == "" {
			return errors.New("fault event has no fault code")
		}
	case TypePartInstalled:
		if (e.Lot == "") == (e.PartSerial == "") {
			return errors.New("part_installed event needs a lot or a part serial, but not both")
		}
	default:
		return fmt.Errorf("unknown event type %q", e.Type)
	}
	return nil
}
