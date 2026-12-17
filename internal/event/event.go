// Package event defines the message that stations send to the MES.
package event

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Event is one thing that happened at a station,
// for example "welding finished, module M-17".
type Event struct {
	ID          string    `json:"event_id"`
	Type        string    `json:"type"`
	WorkOrderID string    `json:"work_order_id"`
	Station     string    `json:"station"`
	Serial      string    `json:"serial"`
	OccurredAt  time.Time `json:"occurred_at"`
}

// KafkaTopic is the Kafka topic that holds all station events.
const KafkaTopic = "station-events"

// StationFinalTest is the last station of the line.
const StationFinalTest = "final_test"

// TypeFinished means that the station finished its work on a product.
const TypeFinished = "finished"

// Parse turns JSON into an Event. It returns an error if the JSON is broken
// or if a required field is empty.
func Parse(data []byte) (Event, error) {
	var e Event
	if err := json.Unmarshal(data, &e); err != nil {
		return Event{}, fmt.Errorf("decode event: %w", err)
	}
	if e.ID == "" || e.Type == "" || e.WorkOrderID == "" || e.Station == "" || e.Serial == "" || e.OccurredAt.IsZero() {
		return Event{}, errors.New("event has an empty required field")
	}
	return e, nil
}
