// Package store keeps the state and the history of the products in PostgreSQL.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

//go:embed migrations/*.sql
var migrations embed.FS

// ErrRejected means that the event can never be applied.
// It does not help to try the same event again.
var ErrRejected = errors.New("event rejected")

// ErrNotFound means that the requested row does not exist.
var ErrNotFound = errors.New("not found")

// ErrConflict means that the request does not agree with the stored data.
var ErrConflict = errors.New("conflict")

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

// isBadData reports whether PostgreSQL refused the values themselves:
// class 22 is a value it cannot store, class 23 is a broken table rule.
func isBadData(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) &&
		(strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23"))
}
