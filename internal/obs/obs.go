// Package obs holds what all programs need to be observed: settings from the
// environment, a small HTTP server for Prometheus metrics and health checks,
// and OpenTelemetry traces.
package obs

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

// Env returns the environment variable, or fallback if it is empty.
func Env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

// Check is a health check. It returns nil when the program can do its work.
type Check func(context.Context) error

// Mux returns an HTTP handler with /metrics, /livez and /healthz.
//
// /livez answers 200 while the process runs. Kubernetes uses it for the
// liveness probe: a restart does not repair a database or a broker that is
// down, so liveness must not depend on them.
//
// /healthz answers 503 if the check fails. Kubernetes uses it for the
// readiness probe: the program gets no work until its dependencies answer.
func Mux(check Check) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n")) //nolint:errcheck
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if check != nil {
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := check(ctx); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		w.Write([]byte("ok\n")) //nolint:errcheck
	})
	return mux
}

// Serve runs the HTTP server until ctx is cancelled.
func Serve(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		// Requests end when ctx ends. Without this, an open live stream
		// would make the shutdown wait.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shutdown) //nolint:errcheck // The program stops anyway.
	if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Retry calls fn until it returns nil or ctx ends. The wait between two calls
// starts at one second and doubles up to maxWait. The errors of fn must tell
// what failed; Retry returns the last one.
//
// Use it to connect to a dependency at start. Kubernetes has no start order:
// the database or the broker can start after the program. A program that
// stops instead gets a restart delay that grows up to five minutes.
func Retry(ctx context.Context, what string, maxWait time.Duration, fn func(context.Context) error) error {
	wait := min(time.Second, maxWait)
	for attempt := 1; ; attempt++ {
		err := fn(ctx)
		if err == nil {
			if attempt > 1 {
				log.Printf("%s: done after %d attempts", what, attempt)
			}
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		log.Printf("%v (attempt %d, next attempt in %s)", err, attempt, wait)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(wait):
		}
		wait = min(2*wait, maxWait)
	}
}

// Background runs Serve and logs an error. Use it for the metrics server
// of a program that has other work.
func Background(ctx context.Context, addr string, h http.Handler) {
	go func() {
		if err := Serve(ctx, addr, h); err != nil {
			log.Printf("HTTP server on %s: %v", addr, err)
		}
	}()
}

// InitTracing sends traces to the OpenTelemetry collector that
// OTEL_EXPORTER_OTLP_ENDPOINT names. Without it, traces are not recorded.
// Call the returned function before the program stops.
func InitTracing(ctx context.Context, service string) (func(), error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return func() {}, nil
	}
	exp, err := otlptracegrpc.New(ctx)
	if err != nil {
		return nil, err
	}
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(semconv.ServiceName(service)))
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res))
	otel.SetTracerProvider(tp)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		tp.Shutdown(ctx) //nolint:errcheck // The program stops anyway.
	}, nil
}
