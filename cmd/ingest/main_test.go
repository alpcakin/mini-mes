package main

import (
	"context"
	"errors"
	"testing"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/twmb/franz-go/pkg/kgo"
)

const validEvent = `{"event_id":"a1","type":"finished","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`

// fakeMessage is an MQTT message that remembers if it was confirmed.
type fakeMessage struct {
	mqtt.Message
	payload string
	acked   bool
}

func (m *fakeMessage) Topic() string   { return "factory/line1/welding/events" }
func (m *fakeMessage) Payload() []byte { return []byte(m.payload) }
func (m *fakeMessage) Ack()            { m.acked = true }

func TestHandle(t *testing.T) {
	tests := []struct {
		name       string
		payload    string
		storeErr   error
		wantStored bool
		wantAck    bool
		wantFail   bool
	}{
		{"valid event", validEvent, nil, true, true, false},
		{"bad event is confirmed but not stored", `{"event_id":`, nil, false, true, false},
		{"Kafka error is not confirmed", validEvent, errors.New("kafka is down"), true, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &fakeMessage{payload: tt.payload}
			var stored *kgo.Record
			failed := false
			b := &bridge{
				store: func(r *kgo.Record) error {
					if m.acked {
						t.Error("message was confirmed before Kafka stored it")
					}
					stored = r
					return tt.storeErr
				},
				fail: func(error) { failed = true },
			}

			b.handle(nil, m)

			if (stored != nil) != tt.wantStored || m.acked != tt.wantAck || failed != tt.wantFail {
				t.Fatalf("stored = %v, acked = %v, failed = %v; want %v, %v, %v",
					stored != nil, m.acked, failed, tt.wantStored, tt.wantAck, tt.wantFail)
			}
			if stored != nil && (string(stored.Key) != "WO-1" || string(stored.Value) != tt.payload) {
				t.Fatalf("wrong record: key %q, value %q", stored.Key, stored.Value)
			}
		})
	}
}

func TestReady(t *testing.T) {
	kafkaUp := func(context.Context) error { return nil }
	kafkaDown := func(context.Context) error { return errors.New("kafka is down") }
	tests := []struct {
		name      string
		mqtt      bool
		kafka     func(context.Context) error
		wantReady bool
	}{
		{"both answer", true, kafkaUp, true},
		{"no MQTT broker", false, kafkaUp, false},
		{"no Kafka", true, kafkaDown, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ready(func() bool { return tt.mqtt }, tt.kafka)(context.Background())
			if (err == nil) != tt.wantReady {
				t.Fatalf("ready() = %v, want ready %v", err, tt.wantReady)
			}
		})
	}
}
