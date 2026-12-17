// Command processor reads station events from Kafka and applies them to the
// database. It tells Kafka that an event is finished only after the database
// has saved it. So an event can arrive twice, but it counts only once.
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

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/store"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	// ctx is cancelled by Ctrl+C, or by SIGTERM when a container stops.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := openStore(ctx, env("DATABASE_URL", "postgres://mes:mes@localhost:5432/mes?sslmode=disable"))
	if err != nil {
		return err
	}
	defer db.Close()

	kafka, err := connectKafka(ctx, env("KAFKA_BROKERS", "localhost:9092"))
	if err != nil {
		return err
	}
	defer kafka.Close()
	log.Printf("reading %s", event.KafkaTopic)

	p := &processor{apply: db.Apply, retryDelay: 2 * time.Second}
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
	apply      func(context.Context, event.Event) (bool, error)
	retryDelay time.Duration
}

// handle applies one record. If the database is down, it waits and tries again,
// so no event is skipped. It returns an error only when ctx is cancelled.
func (p *processor) handle(ctx context.Context, r *kgo.Record) error {
	e, err := event.Parse(r.Value)
	if err != nil {
		logRejected(r, err)
		return nil
	}
	for {
		applied, err := p.apply(ctx, e)
		switch {
		case err == nil && applied:
			log.Printf("applied: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
			return nil
		case err == nil:
			log.Printf("ignored, already applied: %s %s %s (%s)", e.Station, e.Type, e.Serial, e.WorkOrderID)
			return nil
		case errors.Is(err, store.ErrRejected):
			logRejected(r, err)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		log.Printf("could not apply event %s, will try again: %v", e.ID, err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(p.retryDelay):
		}
	}
}

// logRejected prints where the record is, so that it can be found in Kafka.
func logRejected(r *kgo.Record, err error) {
	log.Printf("rejected record (partition %d, offset %d): %v", r.Partition, r.Offset, err)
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

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}
