package kafkatrace

import (
	"context"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

func TestInjectExtract(t *testing.T) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3},
		SpanID:     trace.SpanID{4, 5, 6},
		TraceFlags: trace.FlagsSampled,
	})
	r := &kgo.Record{}
	Inject(trace.ContextWithSpanContext(context.Background(), sc), r)
	if len(r.Headers) == 0 {
		t.Fatal("no header was written")
	}
	got := trace.SpanContextFromContext(Extract(context.Background(), r))
	if got.TraceID() != sc.TraceID() || got.SpanID() != sc.SpanID() {
		t.Fatalf("got %v, want %v", got, sc)
	}
}
