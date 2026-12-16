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
