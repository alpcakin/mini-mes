package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Report tells the order system the result of one pack.
type Report struct {
	ID          string    `json:"report_id"`
	WorkOrderID string    `json:"work_order_id"`
	Serial      string    `json:"serial"`
	Result      string    `json:"result"`
	OccurredAt  time.Time `json:"occurred_at"`
}

// SendReports gives up to limit unsent reports to send, oldest first, and
// marks each report that send accepted. It stops at the first error, because
// the order system is probably down. It returns the number of sent reports.
//
// The rows stay locked until the end. SKIP LOCKED lets a second sender take
// other rows at the same time, so two senders never send the same report.
// A crash after send but before the commit sends a report again: the order
// system must ignore a report ID that it already has.
func (s *Store) SendReports(ctx context.Context, limit int, send func(context.Context, Report) error) (int, error) {
	sent := 0
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT report_id, work_order_id, serial, result, occurred_at FROM outbox
			WHERE sent_at IS NULL ORDER BY id LIMIT $1
			FOR UPDATE SKIP LOCKED`, limit)
		if err != nil {
			return err
		}
		reports, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Report])
		if err != nil {
			return err
		}
		for _, r := range reports {
			if sendErr := send(ctx, r); sendErr != nil {
				_, err := tx.Exec(ctx, `UPDATE outbox SET attempts = attempts + 1, last_error = $2 WHERE report_id = $1`, r.ID, sendErr.Error())
				if err != nil {
					return err
				}
				return nil // Keep the reports that were sent.
			}
			if _, err := tx.Exec(ctx, `UPDATE outbox SET attempts = attempts + 1, last_error = NULL, sent_at = now() WHERE report_id = $1`, r.ID); err != nil {
				return err
			}
			sent++
		}
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("send reports: %w", err)
	}
	return sent, nil
}

// UnsentReports returns the number of reports that wait in the outbox.
func (s *Store) UnsentReports(ctx context.Context) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`).Scan(&n)
	return n, err
}

// Ping checks the database connection.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }
