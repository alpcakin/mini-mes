// Command plc-sim imitates the five stations of the line. It asks the MES for
// the open work orders and builds the packs. Each station reports its events
// over MQTT, like a PLC (the controller of a machine) behind an edge gateway.
//
// Settings: FAULT_RATE, BAD_LOT_RATE, STOP_RATE (0 to 1) and SPEED
// (10 is ten times faster than real time).
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/obs"
	"github.com/alpcakin/mini-mes/internal/plc"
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

	cfg := plc.Config{LotSize: 20}
	for name, dst := range map[string]*float64{
		"FAULT_RATE": &cfg.FaultRate, "BAD_LOT_RATE": &cfg.BadLotRate, "STOP_RATE": &cfg.StopRate, "SPEED": &cfg.Speed,
	} {
		v, err := floatEnv(name)
		if err != nil {
			return err
		}
		*dst = v
	}
	if os.Getenv("FAULT_RATE") == "" {
		cfg.FaultRate = 0.03
	}
	if os.Getenv("STOP_RATE") == "" {
		cfg.StopRate = 0.005
	}

	client := mqtt.NewClient(mqtt.NewClientOptions().
		AddBroker(obs.Env("MQTT_URL", "tcp://localhost:1883")).
		SetClientID("plc-sim").
		SetConnectRetry(true))
	// With ConnectRetry the client tries again until the broker answers.
	token := client.Connect()
	select {
	case <-token.Done():
	case <-ctx.Done():
		return nil
	}
	if err := token.Error(); err != nil {
		return fmt.Errorf("connect to MQTT broker: %w", err)
	}
	defer client.Disconnect(250)

	pub := func(ctx context.Context, e event.Event) error { return publish(ctx, client, e) }
	mesURL := obs.Env("MES_URL", "http://localhost:8080")
	for {
		wo, remaining, err := nextOrder(ctx, mesURL)
		switch {
		case err != nil:
			log.Printf("could not get work orders from the MES: %v", err)
		case remaining > 0:
			log.Printf("building %d packs for work order %s", remaining, wo.ID)
			if err := plc.New(cfg, pub).Run(ctx, wo, remaining); err != nil {
				if ctx.Err() != nil {
					return nil
				}
				log.Printf("line stopped: %v", err)
			} else {
				log.Printf("work order %s: %d packs passed the final test", wo.ID, remaining)
				// The MES needs some time to process the last events. Without
				// this wait, the next question would show missing packs.
				waitUntilDone(ctx, mesURL, wo.ID, time.Minute)
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Second):
		}
	}
}

// waitUntilDone waits until the MES shows the work order as done, or until
// the time limit.
func waitUntilDone(ctx context.Context, mesURL, id string, limit time.Duration) {
	deadline := time.Now().Add(limit)
	for time.Now().Before(deadline) {
		var p store.Progress
		if err := getJSON(ctx, mesURL+"/api/work-orders/"+id, &p); err == nil && p.Done {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
	log.Printf("the MES does not show work order %s as done yet", id)
}

// nextOrder returns the oldest work order that needs more packs.
func nextOrder(ctx context.Context, mesURL string) (store.WorkOrder, int, error) {
	var orders []store.Progress
	if err := getJSON(ctx, mesURL+"/api/work-orders", &orders); err != nil {
		return store.WorkOrder{}, 0, err
	}
	for _, o := range orders {
		if o.Quantity > 0 && o.ModulesPerPack > 0 && !o.Done {
			return o.WorkOrder, o.Quantity - o.Finished, nil
		}
	}
	return store.WorkOrder{}, 0, nil
}

func getJSON(ctx context.Context, url string, v any) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("MES answered %s", resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(v)
}

func publish(ctx context.Context, client mqtt.Client, e event.Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	// QoS 1: the broker must confirm that it received the message. The next
	// event goes out only after the confirmation, so the order is kept.
	token := client.Publish("factory/line1/"+e.Station+"/events", 1, false, data)
	select {
	case <-token.Done():
		return token.Error()
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(10 * time.Second):
		return fmt.Errorf("no confirmation from the broker")
	}
}

func floatEnv(name string) (float64, error) {
	v := os.Getenv(name)
	if v == "" {
		return 0, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("%s must be a positive number, not %q", name, v)
	}
	return f, nil
}
