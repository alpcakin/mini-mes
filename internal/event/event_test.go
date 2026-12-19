package event

import "testing"

func TestParse(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		wantErr bool
	}{
		{"valid", `{"event_id":"a1","type":"finished","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, false},
		{"broken JSON", `{"event_id":`, true},
		{"missing serial", `{"event_id":"a1","type":"finished","work_order_id":"WO-1","station":"welding","occurred_at":"2026-12-16T10:00:00Z"}`, true},
		{"unknown station", `{"event_id":"a1","type":"finished","work_order_id":"WO-1","station":"paint","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, true},
		{"unknown type", `{"event_id":"a1","type":"exploded","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, true},
		{"fault without code", `{"event_id":"a1","type":"fault","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, true},
		{"fault", `{"event_id":"a1","type":"fault","fault_code":"W-12","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, false},
		{"part without lot or serial", `{"event_id":"a1","type":"part_installed","work_order_id":"WO-1","station":"cell_inspection","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, true},
		{"part with lot and serial", `{"event_id":"a1","type":"part_installed","lot":"L1","part_serial":"M-1","work_order_id":"WO-1","station":"cell_inspection","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, true},
		{"cell lot", `{"event_id":"a1","type":"part_installed","lot":"L1","work_order_id":"WO-1","station":"cell_inspection","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, false},
		{"station stopped needs no product", `{"event_id":"a1","type":"station_stopped","station":"welding","occurred_at":"2026-12-16T10:00:00Z"}`, false},
		{"negative cycle time", `{"event_id":"a1","type":"finished","cycle_ms":-1,"work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.input))
			if (err != nil) != tt.wantErr {
				t.Fatalf("Parse() error = %v, wantErr = %v", err, tt.wantErr)
			}
		})
	}
}

func TestKey(t *testing.T) {
	if got := (Event{Type: TypeFinished, WorkOrderID: "WO-1", Station: StationWelding}).Key(); got != "WO-1" {
		t.Errorf("product event key = %q, want WO-1", got)
	}
	if got := (Event{Type: TypeStationStopped, Station: StationWelding}).Key(); got != "station:welding" {
		t.Errorf("station event key = %q, want station:welding", got)
	}
}
