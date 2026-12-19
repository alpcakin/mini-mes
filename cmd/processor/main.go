// Command processor reads station events from Kafka and applies them to the
// database. It tells Kafka that an event is finished only after the database
// has saved it. So an event can arrive twice, but it counts only once.
//
// An event that breaks a rule goes to the dead-letter topic. A second task
// sends the production reports from the outbox table to the order system.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/alpcakin/mini-mes/internal/erp"
	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/kafkatrace"
	"github.com/alpcakin/mini-mes/internal/line"
	"github.com/alpcakin/mini-mes/internal/obs"
	"github.com/alpcakin/mini-mes/internal/store"
	"github.com/alpcakin/mini-mes/internal/wms"
	"github.com/alpcakin/mini-mes/internal/wms/wmspb"
)

var tracer = otel.Tracer("processor")

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// ctx is cancelled by Ctrl+C, or by SIGTERM when a container stops.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdown, err := obs.InitTracing(ctx, "processor")
	if err != nil {
		return err
	}
	defer shutdown()

	var db *store.Store
	err = obs.Retry(ctx, "open database", 10*time.Second, func(ctx context.Context) (err error) {
		db, err = openStore(ctx, obs.Env("DATABASE_URL", "postgres://mes:mes@localhost:5432/mes?sslmode=disable"))
		return err
	})
	if err != nil {
		return err
	}
	defer db.Close()

	var kafka *kgo.Client
	err = obs.Retry(ctx, "connect to Kafka", 10*time.Second, func(ctx context.Context) (err error) {
		kafka, err = connectKafka(ctx, obs.Env("KAFKA_BROKERS", "localhost:9092"))
		return err
	})
	if err != nil {
		return err
	}
	defer kafka.Close()

	conn, err := grpc.NewClient(obs.Env("WMS_ADDR", "localhost:9105"),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	if err != nil {
		return fmt.Errorf("create WMS client: %w", err)
	}
	defer conn.Close()
	lots := wms.NewClient(wmspb.NewLotServiceClient(conn))
	registerBreakerGauge(lots.BreakerState)

	obs.Background(ctx, obs.Env("HTTP_ADDR", ":9102"), obs.Mux(db.Ping))
	go sendReports(ctx, db, erp.NewClient(obs.Env("ERP_URL", "http://localhost:8081")), 2*time.Second)

	p := &processor{
		apply:      db.Apply,
		checkLot:   lots.Check,
		deadLetter: func(ctx context.Context, r *kgo.Record) error { return kafka.ProduceSync(ctx, r).FirstErr() },
		retryDelay: 2 * time.Second,
	}
	log.Printf("reading %s", event.KafkaTopic)
	for {
		// A small batch, so that little work is repeated after a crash.
		fetches := kafka.PollRecords(ctx, 100)
		if ctx.Err() != nil {
			return nil // A normal stop.
		}
		// The Kafka client tries again by itself.
		fetches.EachError(func(_ string, _ int32, err error) {
			log.Printf("could not read from Kafka: %v", err)
		})

		var done []*kgo.Record
		for _, r := range fetches.Records() {
			if err := p.handle(ctx, r); err != nil {
				break // The program stops. The remaining records are read again later.
			}
			done = append(done, r)
		}
		if err := commit(kafka, done); err != nil {
			// Not a problem: Kafka sends the events again and the database
			// ignores them.
			log.Printf("could not save the position in Kafka: %v", err)
		}
	}
}

// commit tells Kafka that the records are finished. It has its own time limit,
// so that it also works while the program stops.
func commit(kafka *kgo.Client, records []*kgo.Record) error {
	if len(records) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return kafka.CommitRecords(ctx, records...)
}

type processor struct {
	apply func(context.Context, event.Event, store.Check) (bool, error)
	// checkLot asks the WMS. If it is nil, all lots are approved.
	checkLot func(context.Context, string) (wms.Result, error)
	// deadLetter stores a record in the dead-letter topic.
	deadLetter func(context.Context, *kgo.Record) error
	retryDelay time.Duration
}

// handle applies one record. If the database or the WMS is down, it waits
// and tries again, so no event is skipped. It returns an error only when ctx
// is cancelled.
func (p *processor) handle(ctx context.Context, r *kgo.Record) error {
	ctx = kafkatrace.Extract(ctx, r)
	ctx, span := tracer.Start(ctx, "process event", trace.WithSpanKind(trace.SpanKindConsumer))
	defer span.End()

	e, err := event.Parse(r.Value)
	if err != nil {
		return p.reject(ctx, r, err)
	}
	span.SetAttributes(attribute.String("event.id", e.ID), attribute.String("event.type", e.Type),
		attribute.String("station", e.Station), attribute.String("serial", e.Serial))

	for {
		start := time.Now()
		applied, err := p.apply(ctx, e, p.check)
		applyDuration.Observe(time.Since(start).Seconds())
		switch {
		case err == nil && applied:
			eventsTotal.WithLabelValues("applied").Inc()
			log.Printf("applied: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
			return nil
		case err == nil:
			eventsTotal.WithLabelValues("duplicate").Inc()
			log.Printf("ignored, already applied: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
			return nil
		case errors.Is(err, store.ErrRejected):
			return p.reject(ctx, r, err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		span.AddEvent("retry", trace.WithAttributes(attribute.String("error", err.Error())))
		retriesTotal.Inc()
		log.Printf("could not apply event %s, will try again: %v", e.ID, err)
		if err := sleep(ctx, p.retryDelay); err != nil {
			return err
		}
	}
}

// check asks the WMS if the cell lot of an event is approved.
func (p *processor) check(ctx context.Context, e event.Event) error {
	if e.Lot == "" || p.checkLot == nil {
		return nil
	}
	res, err := p.checkLot(ctx, e.Lot)
	if err != nil {
		return err // Try again later.
	}
	if !res.Approved {
		return fmt.Errorf("%w: lot %s is not approved: %s", line.ErrRule, e.Lot, res.Reason)
	}
	return nil
}

// reject stores the record in the dead-letter topic, with the reason and the
// place of the original record. It tries until Kafka accepts it.
func (p *processor) reject(ctx context.Context, r *kgo.Record, reason error) error {
	eventsTotal.WithLabelValues("rejected").Inc()
	trace.SpanFromContext(ctx).SetStatus(codes.Error, reason.Error())
	log.Printf("rejected record (partition %d, offset %d): %v", r.Partition, r.Offset, reason)
	dead := &kgo.Record{
		Topic: event.DeadLetterTopic,
		Key:   r.Key,
		Value: r.Value,
		Headers: []kgo.RecordHeader{
			{Key: "error", Value: []byte(reason.Error())},
			{Key: "source-topic", Value: []byte(r.Topic)},
			{Key: "source-partition", Value: []byte(strconv.Itoa(int(r.Partition)))},
			{Key: "source-offset", Value: []byte(strconv.FormatInt(r.Offset, 10))},
		},
	}
	for {
		err := p.deadLetter(ctx, dead)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("could not store record in %s, will try again: %v", event.DeadLetterTopic, err)
		if err := sleep(ctx, p.retryDelay); err != nil {
			return err
		}
	}
}

// sendReports sends the reports in the outbox to the order system, again and
// again, until ctx is cancelled.
func sendReports(ctx context.Context, db *store.Store, client *erp.Client, interval time.Duration) {
	const batch = 50
	for sleep(ctx, interval) == nil {
		for {
			n, err := db.SendReports(ctx, batch, client.SendReport)
			reportsSent.Add(float64(n))
			if err != nil {
				log.Printf("could not send reports: %v", err)
				break
			}
			if n > 0 {
				log.Printf("sent %d production reports", n)
			}
			if n < batch {
				break
			}
		}
		if n, err := db.UnsentReports(ctx); err == nil {
			reportsUnsent.Set(float64(n))
		}
	}
}

// sleep waits, or returns an error when ctx is cancelled first.
func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

func openStore(ctx context.Context, url string) (*store.Store, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return store.Open(ctx, url)
}

func connectKafka(ctx context.Context, brokers string) (*kgo.Client, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		// Processors with the same group name share the partitions.
		kgo.ConsumerGroup("processor"),
		// A crashed processor keeps its partitions until this time ends.
		// The default is 45 s; a shorter time moves them sooner.
		kgo.SessionTimeout(10*time.Second),
		kgo.ConsumeTopics(event.KafkaTopic),
		// Without a saved position, begin with the oldest event.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// We save the position ourselves, after the database write.
		kgo.DisableAutoCommit(),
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
