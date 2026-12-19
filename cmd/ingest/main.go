// Command ingest moves station events from the MQTT broker to Kafka.
// It confirms an MQTT message only after Kafka has stored the event.
// So an event can arrive in Kafka twice, but a crash does not lose it.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/kafkatrace"
	"github.com/alpcakin/mini-mes/internal/obs"
)

var (
	tracer        = otel.Tracer("ingest")
	messagesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "mes_ingest_messages_total",
		Help: "MQTT messages handled by ingest, by result: stored or rejected.",
	}, []string{"result"})
	storeDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "mes_ingest_store_seconds",
		Help:    "Time until Kafka stored one event.",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
	})
)

// The "+" matches any station name.
const mqttTopic = "factory/line1/+/events"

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

	shutdown, err := obs.InitTracing(ctx, "ingest")
	if err != nil {
		return err
	}
	defer shutdown()

	var kafka *kgo.Client
	err = obs.Retry(ctx, "connect to Kafka", 10*time.Second, func(ctx context.Context) (err error) {
		kafka, err = connectKafka(ctx, obs.Env("KAFKA_BROKERS", "localhost:9092"))
		return err
	})
	if err != nil {
		return err
	}
	defer kafka.Close()

	b := &bridge{
		store: func(r *kgo.Record) error { return kafka.ProduceSync(ctx, r).FirstErr() },
		fail:  fail,
	}

	opts := mqtt.NewClientOptions().
		AddBroker(obs.Env("MQTT_URL", "tcp://localhost:1883")).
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

	obs.Background(ctx, obs.Env("HTTP_ADDR", ":9101"), obs.Mux(ready(client.IsConnectionOpen, kafka.Ping)))

	err = obs.Retry(ctx, "connect to MQTT broker", 10*time.Second, func(context.Context) error {
		if token := client.Connect(); token.Wait() && token.Error() != nil {
			return fmt.Errorf("connect to MQTT broker: %w", token.Error())
		}
		return nil
	})
	if err != nil {
		return err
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

// ready is the readiness check of ingest. ingest moves messages from the MQTT
// broker to Kafka, so it is ready only when both answer. IsConnectionOpen is
// false while the MQTT client connects again after a broker restart.
func ready(mqttConnected func() bool, kafkaPing obs.Check) obs.Check {
	return func(ctx context.Context) error {
		if !mqttConnected() {
			return errors.New("not connected to the MQTT broker")
		}
		return kafkaPing(ctx)
	}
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
		messagesTotal.WithLabelValues("rejected").Inc()
		log.Printf("rejected message on %s: %v", m.Topic(), err)
		// Confirm it. If not, the broker sends the same bad message again.
		m.Ack()
		return
	}

	ctx, span := tracer.Start(context.Background(), "ingest event", trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attribute.String("event.id", e.ID), attribute.String("station", e.Station)))
	defer span.End()
	r := &kgo.Record{
		Topic: event.KafkaTopic,
		// Kafka keeps the order of events that have the same key.
		Key:   []byte(e.Key()),
		Value: m.Payload(),
	}
	kafkatrace.Inject(ctx, r)
	start := time.Now()
	err = b.store(r)
	storeDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		// The Kafka client has already retried. Stop without a confirmation:
		// the broker sends the message again after a restart.
		b.fail(fmt.Errorf("store event %s in Kafka: %w", e.ID, err))
		return
	}
	m.Ack()
	messagesTotal.WithLabelValues("stored").Inc()
	log.Printf("stored: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
}
