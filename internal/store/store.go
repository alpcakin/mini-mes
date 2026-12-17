// Package store keeps the state and the history of the products in PostgreSQL.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"

	"github.com/alpcakin/mini-mes/internal/event"
)

//go:embed migrations/*.sql
var migrations embed.FS

// ErrRejected means that the event can never be applied.
// It does not help to try the same event again.
var ErrRejected = errors.New("event rejected")

// Store reads and writes the database.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to the database and creates or updates the tables.
func Open(ctx context.Context, url string) (*Store, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	if err := migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, fmt.Errorf("update database tables: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close closes all database connections.
func (s *Store) Close() { s.pool.Close() }

func migrate(ctx context.Context, pool *pgxpool.Pool) error {
	files, err := fs.Sub(migrations, "migrations")
	if err != nil {
		return err
	}
	// The lock lets only one process change the tables at a time.
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return err
	}
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, db, files, goose.WithSessionLocker(locker))
	if err != nil {
		return err
	}
	_, err = provider.Up(ctx)
	return err
}

// Apply saves the event and updates its product. Both changes succeed, or
// neither does. It returns false if the event was already applied.
func (s *Store) Apply(ctx context.Context, e event.Event) (bool, error) {
	if e.Type != event.TypeFinished {
		return false, fmt.Errorf("%w: unknown type %q", ErrRejected, e.Type)
	}
	applied := false
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		applied, err = apply(ctx, tx, e)
		return err
	})
	if err != nil {
		if isBadData(err) {
			err = fmt.Errorf("%w: %w", ErrRejected, err)
		}
		return false, err
	}
	return applied, nil
}

func apply(ctx context.Context, tx pgx.Tx, e event.Event) (bool, error) {
	// The order system does not exist yet, so the first event creates the order.
	// The quantity stays empty.
	_, err := tx.Exec(ctx, `INSERT INTO work_orders (id) VALUES ($1) ON CONFLICT DO NOTHING`, e.WorkOrderID)
	if err != nil {
		return false, fmt.Errorf("save work order: %w", err)
	}

	state := "on_line"
	if e.Station == event.StationFinalTest {
		state = "finished"
	}
	// This adds a new product. A known product changes only further below,
	// when we are sure that the event is new.
	_, err = tx.Exec(ctx, `
		INSERT INTO products (serial, work_order_id, station, state, updated_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING`,
		e.Serial, e.WorkOrderID, e.Station, state, e.OccurredAt)
	if err != nil {
		return false, fmt.Errorf("save product: %w", err)
	}

	tag, err := tx.Exec(ctx, `
		INSERT INTO events (event_id, type, work_order_id, station, serial, occurred_at)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT DO NOTHING`,
		e.ID, e.Type, e.WorkOrderID, e.Station, e.Serial, e.OccurredAt)
	if err != nil {
		return false, fmt.Errorf("save event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil // We already have this event.
	}

	tag, err = tx.Exec(ctx, `
		UPDATE products SET station = $3, state = $4, updated_at = $5
		WHERE serial = $1 AND work_order_id = $2`,
		e.Serial, e.WorkOrderID, e.Station, state, e.OccurredAt)
	if err != nil {
		return false, fmt.Errorf("update product: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return false, fmt.Errorf("%w: product %s belongs to another work order", ErrRejected, e.Serial)
	}
	return true, nil
}

// isBadData reports whether PostgreSQL refused the values themselves:
// class 22 is a value it cannot store, class 23 is a broken table rule.
func isBadData(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) &&
		(strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23"))
}
