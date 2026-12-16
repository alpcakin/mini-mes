// Command plc-sim imitates a station. Every two seconds it reports over MQTT
// that the welding station finished one module.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/alpcakin/mini-mes/internal/event"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// ctx is cancelled when the user presses Ctrl+C.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	url := os.Getenv("MQTT_URL")
	if url == "" {
		url = "tcp://localhost:1883"
	}
	client := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(url).SetClientID("plc-sim"))
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return fmt.Errorf("connect to MQTT broker: %w", token.Error())
	}
	defer client.Disconnect(250)

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for n := 1; ; n++ {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}

		e := event.Event{
			ID:          newID(),
			Type:        event.TypeFinished,
			WorkOrderID: "WO-1",
			Station:     "welding",
			Serial:      fmt.Sprintf("M-%d", n),
			OccurredAt:  time.Now().UTC(),
		}
		if err := publish(client, e); err != nil {
			log.Printf("could not send %s: %v", e.Serial, err)
			continue
		}
		log.Printf("sent: %s %s %s", e.Station, e.Type, e.Serial)
	}
}

func publish(client mqtt.Client, e event.Event) error {
	data, err := json.Marshal(e)
	if err != nil {
		return err
	}
	// QoS 1: the broker must confirm that it received the message.
	token := client.Publish("factory/line1/"+e.Station+"/events", 1, false, data)
	if !token.WaitTimeout(5 * time.Second) {
		return fmt.Errorf("no confirmation from the broker")
	}
	return token.Error()
}

func newID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}
