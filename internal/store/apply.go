package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/line"
)

// errDuplicate ends the transaction of an event that is already saved.
var errDuplicate = errors.New("duplicate event")

// Check is an extra test of a new event, for example a question to another
// system. An error that wraps line.ErrRule rejects the event. Another error
// means "try again later".
type Check func(context.Context, event.Event) error

// Apply saves the event and updates its product. All changes succeed, or
// none does. It returns false if the event was already applied. If the event
// breaks a rule of the line, the error wraps ErrRejected. check can be nil;
// it runs only for a new event.
func (s *Store) Apply(ctx context.Context, e event.Event, check Check) (bool, error) {
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return apply(ctx, tx, e, check)
	})
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, errDuplicate):
		return false, nil
	case errors.Is(err, line.ErrRule) || isBadData(err):
		return false, fmt.Errorf("%w: %w", ErrRejected, err)
	}
	return false, err
}

func apply(ctx context.Context, tx pgx.Tx, e event.Event, check Check) error {
	// Check for a repeated event first. A repeated event can be older than the
	// state of its product, so the rules would reject it.
	var seen bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE event_id = $1)`, e.ID).Scan(&seen); err != nil {
		return fmt.Errorf("look for event: %w", err)
	}
	if seen {
		return errDuplicate
	}
	if check != nil {
		if err := check(ctx, e); err != nil {
			return err
		}
	}

	if e.IsStationEvent() {
		return applyStation(ctx, tx, e)
	}

	recipe, err := loadRecipe(ctx, tx, e.WorkOrderID)
	if err != nil {
		return err
	}
	// FOR UPDATE makes other transactions wait for this one. Events of one
	// work order arrive in order, so this is only a safety net.
	before, err := loadProduct(ctx, tx, e.Serial)
	if err != nil {
		return err
	}
	var part *line.Part
	if e.PartSerial != "" {
		if part, err = loadPart(ctx, tx, e.PartSerial); err != nil {
			return err
		}
	}

	after, err := line.Next(before, e, recipe, part)
	if err != nil {
		return err
	}
	if err := saveProduct(ctx, tx, after, e); err != nil {
		return err
	}
	if err := insertEvent(ctx, tx, e); err != nil {
		return err
	}
	if part != nil {
		_, err := tx.Exec(ctx, `INSERT INTO pack_modules (module_serial, pack_serial, installed_at) VALUES ($1, $2, $3)`,
			e.PartSerial, e.Serial, e.OccurredAt)
		if err != nil {
			return fmt.Errorf("save module in pack: %w", err)
		}
	}

	// A pack is the product of the work order. Report its result to the order
	// system through the outbox.
	if after.Kind == line.KindPack && (after.State == line.StateFinished || after.State == line.StateScrap) {
		_, err := tx.Exec(ctx, `
			INSERT INTO outbox (report_id, work_order_id, serial, result, occurred_at)
			VALUES ($1, $2, $3, $4, $5)`,
			"report-"+e.ID, e.WorkOrderID, e.Serial, after.State, e.OccurredAt)
		if err != nil {
			return fmt.Errorf("save production report: %w", err)
		}
	}
	return nil
}

func applyStation(ctx context.Context, tx pgx.Tx, e event.Event) error {
	// An older event does not change a newer state.
	_, err := tx.Exec(ctx, `
		INSERT INTO stations (name, running, updated_at) VALUES ($1, $2, $3)
		ON CONFLICT (name) DO UPDATE SET running = EXCLUDED.running, updated_at = EXCLUDED.updated_at
		WHERE stations.updated_at <= EXCLUDED.updated_at`,
		e.Station, e.Type == event.TypeStationRunning, e.OccurredAt)
	if err != nil {
		return fmt.Errorf("save station state: %w", err)
	}
	return insertEvent(ctx, tx, e)
}

func loadRecipe(ctx context.Context, tx pgx.Tx, workOrderID string) (line.Recipe, error) {
	var modules *int
	err := tx.QueryRow(ctx, `SELECT modules_per_pack FROM work_orders WHERE id = $1`, workOrderID).Scan(&modules)
	if errors.Is(err, pgx.ErrNoRows) {
		return line.Recipe{}, fmt.Errorf("%w: unknown work order %s", line.ErrRule, workOrderID)
	}
	if err != nil {
		return line.Recipe{}, fmt.Errorf("load work order: %w", err)
	}
	if modules == nil {
		return line.Recipe{}, fmt.Errorf("%w: work order %s has no recipe", line.ErrRule, workOrderID)
	}
	return line.Recipe{ModulesPerPack: *modules}, nil
}

const productColumns = `serial, work_order_id, kind, station, phase, state, faults, coalesce(lot, ''), modules`

func scanProduct(row pgx.Row) (*line.Product, error) {
	var p line.Product
	err := row.Scan(&p.Serial, &p.WorkOrderID, &p.Kind, &p.Station, &p.Phase, &p.State, &p.Faults, &p.Lot, &p.Modules)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load product: %w", err)
	}
	return &p, nil
}

func loadProduct(ctx context.Context, tx pgx.Tx, serial string) (*line.Product, error) {
	return scanProduct(tx.QueryRow(ctx, `SELECT `+productColumns+` FROM products WHERE serial = $1 FOR UPDATE`, serial))
}

func loadPart(ctx context.Context, tx pgx.Tx, serial string) (*line.Part, error) {
	p, err := loadProduct(ctx, tx, serial)
	if err != nil || p == nil {
		return nil, err
	}
	part := &line.Part{Product: *p}
	err = tx.QueryRow(ctx, `SELECT coalesce((SELECT pack_serial FROM pack_modules WHERE module_serial = $1), '')`, serial).Scan(&part.InPack)
	if err != nil {
		return nil, fmt.Errorf("load pack of module: %w", err)
	}
	return part, nil
}

func saveProduct(ctx context.Context, tx pgx.Tx, p line.Product, e event.Event) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO products (serial, work_order_id, kind, station, phase, state, faults, lot, modules, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, nullif($8, ''), $9, $10)
		ON CONFLICT (serial) DO UPDATE SET
			station = EXCLUDED.station, phase = EXCLUDED.phase, state = EXCLUDED.state,
			faults = EXCLUDED.faults, lot = EXCLUDED.lot, modules = EXCLUDED.modules,
			updated_at = EXCLUDED.updated_at`,
		p.Serial, p.WorkOrderID, p.Kind, p.Station, p.Phase, p.State, p.Faults, p.Lot, p.Modules, e.OccurredAt)
	if err != nil {
		return fmt.Errorf("save product: %w", err)
	}
	return nil
}

func insertEvent(ctx context.Context, tx pgx.Tx, e event.Event) error {
	tag, err := tx.Exec(ctx, `
		INSERT INTO events (event_id, type, work_order_id, station, serial, occurred_at, cycle_ms, fault_code, lot, part_serial)
		VALUES ($1, $2, nullif($3, ''), $4, nullif($5, ''), $6, nullif($7, 0), nullif($8, ''), nullif($9, ''), nullif($10, ''))
		ON CONFLICT DO NOTHING`,
		e.ID, e.Type, e.WorkOrderID, e.Station, e.Serial, e.OccurredAt, e.CycleMS, e.FaultCode, e.Lot, e.PartSerial)
	if err != nil {
		return fmt.Errorf("save event: %w", err)
	}
	if tag.RowsAffected() == 0 {
		// Another transaction saved the same event in the meantime.
		return errDuplicate
	}
	return nil
}
