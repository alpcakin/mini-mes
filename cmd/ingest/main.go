// Command ingest moves station events from the MQTT broker to Kafka.
// It confirms an MQTT message only after Kafka has stored the event.
// So an event can arrive in Kafka twice, but a crash does not lose it.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alpcakin/mini-mes/internal/event"
)

const (
	// The "+" matches any station name.
	mqttTopic  = "factory/line1/+/events"
	kafkaTopic = "station-events"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// stopped is cancelled by Ctrl+C, or by SIGTERM when a container stops.
	stopped, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// ctx is cancelled by the same signals, or by fail, which keeps its error.
	ctx, fail := context.WithCancelCause(stopped)
	defer fail(nil)

	kafka, err := connectKafka(ctx, env("KAFKA_BROKERS", "localhost:9092"))
	if err != nil {
		return err
	}
	defer kafka.Close()

	b := &bridge{
		store: func(r *kgo.Record) error { return kafka.ProduceSync(ctx, r).FirstErr() },
		fail:  fail,
	}

	opts := mqtt.NewClientOptions().
		AddBroker(env("MQTT_URL", "tcp://localhost:1883")).
		SetClientID("ingest").
		// The broker keeps our messages while ingest is stopped.
		SetCleanSession(false).
		// The bridge confirms each message itself.
		SetAutoAckDisabled(true)
	// Subscribe after every connect, so that it also works after a reconnect.
	opts.SetOnConnectHandler(func(c mqtt.Client) {
		if token := c.Subscribe(mqttTopic, 1, b.handle); token.Wait() && token.Error() != nil {
			log.Printf("could not subscribe: %v", token.Error())
			return
		}
		log.Printf("listening on %s", mqttTopic)
	})

	client := mqtt.NewClient(opts)
	// The broker can send kept messages before the subscribe call is finished,
	// so the handler must be ready before we connect.
	client.AddRoute(mqttTopic, b.handle)
	if token := client.Connect(); token.Wait() && token.Error() != nil {
		return fmt.Errorf("connect to MQTT broker: %w", token.Error())
	}
	defer client.Disconnect(250)

	<-ctx.Done()
	// Close Kafka first. This ends a handler that still waits for Kafka.
	kafka.Close()
	if stopped.Err() != nil {
		return nil // A normal stop.
	}
	return context.Cause(ctx)
}

func connectKafka(ctx context.Context, brokers string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.WithLogger(kgo.BasicLogger(os.Stderr, kgo.LogLevelWarn, nil)),
	)
	if err != nil {
		return nil, fmt.Errorf("create Kafka client: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("connect to Kafka: %w", err)
	}
	return client, nil
}

// bridge moves one message at a time from MQTT to Kafka.
type bridge struct {
	// store returns nil only after Kafka has stored the record.
	store func(*kgo.Record) error
	// fail stops the program.
	fail func(error)
}

// handle runs once for every message. It waits until Kafka has stored the
// event. While it waits, no other message is handled, so the order is kept.
func (b *bridge) handle(_ mqtt.Client, m mqtt.Message) {
	e, err := event.Parse(m.Payload())
	if err != nil {
		log.Printf("rejected message on %s: %v", m.Topic(), err)
		// Confirm it. If not, the broker sends the same bad message again.
		m.Ack()
		return
	}

	err = b.store(&kgo.Record{
		Topic: kafkaTopic,
		// Kafka keeps the order of events that have the same key.
		Key:   []byte(e.WorkOrderID),
		Value: m.Payload(),
	})
	if err != nil {
		// The Kafka client has already retried. Stop without a confirmation:
		// the broker sends the message again after a restart.
		b.fail(fmt.Errorf("store event %s in Kafka: %w", e.ID, err))
		return
	}
	m.Ack()
	log.Printf("stored: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
