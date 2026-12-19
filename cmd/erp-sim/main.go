// Command erp-sim imitates the order system (ERP). At start it sends the work
// orders in ORDERS to the MES and tries again until the MES accepts them.
// Then it receives the production reports. Its failures can be changed while
// it runs:
//
//	curl -X PUT localhost:8081/faults -d '{"delay":"2s","error_rate":0.5}'
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"

	"github.com/alpcakin/mini-mes/internal/erp"
	"github.com/alpcakin/mini-mes/internal/obs"
	"github.com/alpcakin/mini-mes/internal/sim"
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

	shutdown, err := obs.InitTracing(ctx, "erp-sim")
	if err != nil {
		return err
	}
	defer shutdown()

	faults, err := sim.FaultsFromEnv()
	if err != nil {
		return err
	}
	orders, err := erp.ParseOrders(obs.Env("ORDERS", "WO-1:20:2"))
	if err != nil {
		return err
	}

	s := erp.NewSim(faults)
	mux := obs.Mux(nil)
	s.Register(mux)
	go sendOrders(ctx, obs.Env("MES_URL", "http://localhost:8080"), orders)

	addr := obs.Env("HTTP_ADDR", ":8081")
	log.Printf("order system listening on %s", addr)
	return obs.Serve(ctx, addr, otelhttp.NewHandler(mux, "erp-sim"))
}

// sendOrders sends each order until the MES accepts it. PUT is idempotent,
// so a repeated order after a timeout does no harm.
func sendOrders(ctx context.Context, mesURL string, orders []store.WorkOrder) {
	client := &http.Client{Timeout: 5 * time.Second, Transport: otelhttp.NewTransport(http.DefaultTransport)}
	for _, o := range orders {
		wait := time.Second
		for {
			err := sendOrder(ctx, client, mesURL, o)
			if err == nil {
				log.Printf("MES accepted work order %s: %d packs, %d modules each", o.ID, o.Quantity, o.ModulesPerPack)
				break
			}
			if errors.Is(err, errRefused) {
				log.Printf("MES refused work order %s: %v", o.ID, err)
				break
			}
			log.Printf("could not send work order %s, will try again in %s: %v", o.ID, wait, err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(wait):
			}
			wait = min(2*wait, 30*time.Second)
		}
	}
}

// errRefused means that the MES will never accept the order.
var errRefused = errors.New("order refused")

func sendOrder(ctx context.Context, client *http.Client, mesURL string, o store.WorkOrder) error {
	body, _ := json.Marshal(map[string]int{"quantity": o.Quantity, "modules_per_pack": o.ModulesPerPack})
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, mesURL+"/api/work-orders/"+o.ID, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated:
		return nil
	case resp.StatusCode/100 == 4:
		// The same request will fail again.
		return fmt.Errorf("%w: MES answered %s", errRefused, resp.Status)
	}
	return fmt.Errorf("MES answered %s", resp.Status)
}
