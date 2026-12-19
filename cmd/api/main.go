// Command api answers questions about production over HTTP, receives work
// orders from the order system and serves the live page.
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/alpcakin/mini-mes/internal/api"
	"github.com/alpcakin/mini-mes/internal/obs"
	"github.com/alpcakin/mini-mes/internal/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdown, err := obs.InitTracing(ctx, "api")
	if err != nil {
		return err
	}
	defer shutdown()

	var db *store.Store
	err = obs.Retry(ctx, "open database", 10*time.Second, func(ctx context.Context) (err error) {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		db, err = store.Open(ctx, obs.Env("DATABASE_URL", "postgres://mes:mes@localhost:5432/mes?sslmode=disable"))
		return err
	})
	if err != nil {
		return err
	}
	defer db.Close()

	cfg := api.DefaultConfig
	if v := os.Getenv("FAULT_RATE_LIMIT"); v != "" {
		if cfg.FaultRateLimit, err = strconv.ParseFloat(v, 64); err != nil {
			return errors.New("FAULT_RATE_LIMIT must be a number")
		}
	}
	if v := os.Getenv("WINDOW"); v != "" {
		if cfg.Window, err = time.ParseDuration(v); err != nil {
			return errors.New("WINDOW must be a duration, for example 15m")
		}
	}
	srv := api.New(db, cfg)
	prometheus.MustRegister(srv.Collector())

	mux := obs.Mux(db.Ping)
	srv.Register(mux)
	addr := obs.Env("HTTP_ADDR", ":8080")
	log.Printf("API listening on %s", addr)
	return obs.Serve(ctx, addr, otelhttp.NewHandler(mux, "api"))
}
