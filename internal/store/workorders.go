package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// WorkOrder is an order from the order system: "produce Quantity packs".
type WorkOrder struct {
	ID             string `json:"id"`
	Quantity       int    `json:"quantity"`
	ModulesPerPack int    `json:"modules_per_pack"`
}

// PutWorkOrder saves a work order. It is idempotent: the same order a second
// time changes nothing and returns false. A different order with a known ID
// returns ErrConflict.
//
// An older version of the processor created orders without values. Such an
// order gets the values and counts as new.
func (s *Store) PutWorkOrder(ctx context.Context, w WorkOrder) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO work_orders (id, planned_quantity, modules_per_pack) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO UPDATE
			SET planned_quantity = EXCLUDED.planned_quantity, modules_per_pack = EXCLUDED.modules_per_pack
			WHERE work_orders.planned_quantity IS NULL AND work_orders.modules_per_pack IS NULL`,
		w.ID, w.Quantity, w.ModulesPerPack)
	if err != nil {
		if isBadData(err) {
			return false, fmt.Errorf("%w: %w", ErrConflict, err)
		}
		return false, fmt.Errorf("save work order: %w", err)
	}
	if tag.RowsAffected() == 1 {
		return true, nil
	}
	var quantity, modules *int
	err = s.pool.QueryRow(ctx, `SELECT planned_quantity, modules_per_pack FROM work_orders WHERE id = $1`, w.ID).Scan(&quantity, &modules)
	if err != nil {
		return false, fmt.Errorf("load work order: %w", err)
	}
	if quantity == nil || modules == nil || *quantity != w.Quantity || *modules != w.ModulesPerPack {
		return false, fmt.Errorf("%w: work order %s exists with other values", ErrConflict, w.ID)
	}
	return false, nil
}

// Progress tells how far a work order is. The counts are packs.
type Progress struct {
	WorkOrder
	CreatedAt time.Time `json:"created_at"`
	Finished  int       `json:"finished"`
	OnLine    int       `json:"on_line"`
	Rework    int       `json:"rework"`
	Scrap     int       `json:"scrap"`
	// Modules is the number of finished modules that are not in a pack yet.
	Modules int `json:"free_modules"`
	// Done is true when enough packs are finished.
	Done bool `json:"done"`
}

const progressQuery = `
	SELECT w.id, coalesce(w.planned_quantity, 0), coalesce(w.modules_per_pack, 0), w.created_at,
		count(*) FILTER (WHERE p.kind = 'pack' AND p.state = 'finished'),
		count(*) FILTER (WHERE p.kind = 'pack' AND p.state = 'on_line'),
		count(*) FILTER (WHERE p.kind = 'pack' AND p.state = 'rework'),
		count(*) FILTER (WHERE p.kind = 'pack' AND p.state = 'scrap'),
		count(*) FILTER (WHERE p.kind = 'module' AND p.state = 'finished'
			AND NOT EXISTS (SELECT 1 FROM pack_modules pm WHERE pm.module_serial = p.serial))
	FROM work_orders w
	LEFT JOIN products p ON p.work_order_id = w.id`

func scanProgress(rows pgx.CollectableRow) (Progress, error) {
	var p Progress
	err := rows.Scan(&p.ID, &p.Quantity, &p.ModulesPerPack, &p.CreatedAt, &p.Finished, &p.OnLine, &p.Rework, &p.Scrap, &p.Modules)
	p.Done = p.Quantity > 0 && p.Finished >= p.Quantity
	return p, err
}

// WorkOrders returns the progress of all work orders, oldest first.
func (s *Store) WorkOrders(ctx context.Context) ([]Progress, error) {
	rows, err := s.pool.Query(ctx, progressQuery+` GROUP BY w.id ORDER BY w.created_at, w.id`)
	if err != nil {
		return nil, fmt.Errorf("load work orders: %w", err)
	}
	list, err := pgx.CollectRows(rows, scanProgress)
	if err != nil {
		return nil, fmt.Errorf("load work orders: %w", err)
	}
	return list, nil
}

// WorkOrderProgress returns the progress of one work order.
func (s *Store) WorkOrderProgress(ctx context.Context, id string) (Progress, error) {
	rows, err := s.pool.Query(ctx, progressQuery+` WHERE w.id = $1 GROUP BY w.id`, id)
	if err != nil {
		return Progress{}, fmt.Errorf("load work order: %w", err)
	}
	p, err := pgx.CollectExactlyOneRow(rows, scanProgress)
	if errors.Is(err, pgx.ErrNoRows) {
		return Progress{}, ErrNotFound
	}
	if err != nil {
		return Progress{}, fmt.Errorf("load work order: %w", err)
	}
	return p, nil
}
