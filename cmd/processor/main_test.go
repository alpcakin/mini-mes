package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/store"
)

const validEvent = `{"event_id":"a1","type":"finished","work_order_id":"WO-1","station":"welding","serial":"M-17","occurred_at":"2026-12-16T10:00:00Z"}`

func TestHandle(t *testing.T) {
	down := errors.New("database is down")
	tests := []struct {
		name      string
		value     string
		results   []error // one for each expected call of apply
		wantCalls int
	}{
		{"valid event", validEvent, []error{nil}, 1},
		{"broken JSON is skipped", `{"event_id":`, nil, 0},
		{"rejected event is not tried again", validEvent, []error{fmt.Errorf("%w: test", store.ErrRejected)}, 1},
		{"database error is tried again", validEvent, []error{down, down, nil}, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			p := &processor{apply: func(context.Context, event.Event) (bool, error) {
				calls++
				return true, tt.results[calls-1]
			}}
			if err := p.handle(context.Background(), &kgo.Record{Value: []byte(tt.value)}); err != nil {
				t.Fatalf("handle() error = %v", err)
			}
			if calls != tt.wantCalls {
				t.Fatalf("apply was called %d times, want %d", calls, tt.wantCalls)
			}
		})
	}
}

func TestHandleStopsWhileDatabaseIsDown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	p := &processor{apply: func(context.Context, event.Event) (bool, error) {
		cancel()
		return false, errors.New("database is down")
	}}
	// The error tells the caller not to commit this record.
	if err := p.handle(ctx, &kgo.Record{Value: []byte(validEvent)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("handle() error = %v, want context.Canceled", err)
	}
}
