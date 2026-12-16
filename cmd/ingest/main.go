// Command ingest receives station events from the MQTT broker.
// For now it only prints them. The next step is to write them to Kafka.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"

	mqtt "github.com/eclipse/paho.mqtt.golang"

	"github.com/alpcakin/mini-mes/internal/event"
)

// The "+" matches any station name.
const topic = "factory/line1/+/events"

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
	opts := mqtt.NewClientOptions().AddBroker(url).SetClientID("ingest")
	// Subscribe after every connect, so that it also works after a reconnect.
	opts.SetOnConnectHandler(func(c mqtt.Client) {
		if token := c.Subscribe(topic, 1, handle); token.Wait() && token.Error() != nil {
			log.Printf("could not subscribe: %v", token.Error())
			return
		}
		log.Printf("listening on %s", topic)
	})

	client := mqtt.NewClient(opts)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return fmt.Errorf("connect to MQTT broker: %w", token.Error())
	}
	defer client.Disconnect(250)

	<-ctx.Done()
	return nil
}

// handle runs once for every message.
func handle(_ mqtt.Client, m mqtt.Message) {
	e, err := event.Parse(m.Payload())
	if err != nil {
		log.Printf("rejected message on %s: %v", m.Topic(), err)
		return
	}
	log.Printf("received: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
}
