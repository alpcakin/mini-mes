package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/line"
	"github.com/alpcakin/mini-mes/internal/store"
	"github.com/alpcakin/mini-mes/internal/wms"
)

const validEvent = `{"event_id":"a1","type":"finished","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`
const lotEvent = `{"event_id":"a2","type":"part_installed","lot":"LOT-1","work_order_id":"WO-1","station":"cell_inspection","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`

func TestHandle(t *testing.T) {
	down := errors.New("database is down")
	tests := []struct {
		name      string
		value     string
		results   []error // one for each expected call of apply
		wantCalls int
		wantDead  bool
	}{
		{"valid event", validEvent, []error{nil}, 1, false},
		{"broken JSON goes to the dead-letter topic", `{"event_id":`, nil, 0, true},
		{"rejected event is not tried again", validEvent, []error{fmt.Errorf("%w: test", store.ErrRejected)}, 1, true},
		{"database error is tried again", validEvent, []error{down, down, nil}, 3, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			var dead *kgo.Record
			p := &processor{
				apply: func(context.Context, event.Event, store.Check) (bool, error) {
					calls++
					return true, tt.results[calls-1]
				},
				deadLetter: func(_ context.Context, r *kgo.Record) error { dead = r; return nil },
			}
			if err := p.handle(context.Background(), &kgo.Record{Topic: event.KafkaTopic, Offset: 7, Value: []byte(tt.value)}); err != nil {
				t.Fatalf("handle() error = %v", err)
			}
			if calls != tt.wantCalls {
				t.Fatalf("apply was called %d times, want %d", calls, tt.wantCalls)
			}
			if (dead != nil) != tt.wantDead {
				t.Fatalf("dead-letter record = %v, want %v", dead != nil, tt.wantDead)
			}
			if dead != nil && (dead.Topic != event.DeadLetterTopic || string(dead.Value) != tt.value || len(dead.Headers) != 4) {
				t.Fatalf("wrong dead-letter record: %+v", dead)
			}
		})
	}
}

func TestDeadLetterIsTriedAgain(t *testing.T) {
	tries := 0
	p := &processor{deadLetter: func(context.Context, *kgo.Record) error {
		tries++
		if tries < 3 {
			return errors.New("kafka is down")
		}
		return nil
	}}
	if err := p.handle(context.Background(), &kgo.Record{Value: []byte(`{`)}); err != nil || tries != 3 {
		t.Fatalf("handle() = %v after %d tries", err, tries)
	}
}

func TestHandleStopsWhileDatabaseIsDown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := &processor{apply: func(context.Context, event.Event, store.Check) (bool, error) {
		cancel()
		return false, errors.New("database is down")
	}}
	// The error tells the caller not to commit this record.
	if err := p.handle(ctx, &kgo.Record{Value: []byte(validEvent)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("handle() error = %v, want context.Canceled", err)
	}
}

func TestCheck(t *testing.T) {
	e, err := event.Parse([]byte(lotEvent))
	if err != nil {
		t.Fatal(err)
	}
	down := errors.New("WMS is down")
	tests := []struct {
		name     string
		result   wms.Result
		err      error
		wantRule bool
		wantErr  bool
	}{
		{"approved", wms.Result{Approved: true}, nil, false, false},
		{"not approved", wms.Result{Reason: "failed"}, nil, true, true},
		{"WMS down", wms.Result{}, down, false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := &processor{checkLot: func(context.Context, string) (wms.Result, error) { return tt.result, tt.err }}
			err := p.check(context.Background(), e)
			if (err != nil) != tt.wantErr || errors.Is(err, line.ErrRule) != tt.wantRule {
				t.Fatalf("check() error = %v", err)
			}
		})
	}
}
