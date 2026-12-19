// Command wms-sim imitates the warehouse system (WMS). It answers over gRPC
// whether a cell lot is approved. Its failures can be changed while it runs:
//
//	curl -X PUT localhost:9104/faults -d '{"delay":"2s","error_rate":0.5}'
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/alpcakin/mini-mes/internal/obs"
	"github.com/alpcakin/mini-mes/internal/sim"
	"github.com/alpcakin/mini-mes/internal/wms"
	"github.com/alpcakin/mini-mes/internal/wms/wmspb"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdown, err := obs.InitTracing(ctx, "wms-sim")
	if err != nil {
		return err
	}
	defer shutdown()

	faults, err := sim.FaultsFromEnv()
	if err != nil {
		return err
	}
	blocked := make(map[string]bool)
	for lot := range strings.SplitSeq(os.Getenv("BLOCKED_LOTS"), ",") {
		if lot = strings.TrimSpace(lot); lot != "" {
			blocked[lot] = true
		}
	}

	addr := obs.Env("GRPC_ADDR", ":9105")
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", addr, err)
	}
	srv := grpc.NewServer(grpc.StatsHandler(otelgrpc.NewServerHandler()))
	wmspb.RegisterLotServiceServer(srv, &wms.Server{Faults: faults, Blocked: blocked})
	healthpb.RegisterHealthServer(srv, health.NewServer())

	mux := obs.Mux(nil)
	mux.Handle("/faults", faults.Handler())
	obs.Background(ctx, obs.Env("HTTP_ADDR", ":9104"), mux)

	go func() {
		<-ctx.Done()
		srv.GracefulStop()
	}()
	log.Printf("WMS listening on %s", addr)
	return srv.Serve(lis)
}
