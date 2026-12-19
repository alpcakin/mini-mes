package store

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/alpcakin/mini-mes/internal/event"
	"github.com/alpcakin/mini-mes/internal/line"
)

// HistoryEvent is one line of the history of a product.
type HistoryEvent struct {
	ID         string    `json:"event_id"`
	Type       string    `json:"type"`
	Station    string    `json:"station"`
	OccurredAt time.Time `json:"occurred_at"`
	CycleMS    int64     `json:"cycle_ms,omitempty"`
	FaultCode  string    `json:"fault_code,omitempty"`
	Lot        string    `json:"lot,omitempty"`
	PartSerial string    `json:"part_serial,omitempty"`
}

// Module is a module inside a pack, with its cell lot.
type Module struct {
	Serial string `json:"serial"`
	Lot    string `json:"lot"`
}

// History is everything that the MES knows about one product.
type History struct {
	Serial      string         `json:"serial"`
	WorkOrderID string         `json:"work_order_id"`
	Kind        string         `json:"kind"`
	Station     string         `json:"station"`
	Phase       string         `json:"phase"`
	State       string         `json:"state"`
	Faults      int            `json:"faults"`
	Lot         string         `json:"lot,omitempty"`
	Pack        string         `json:"pack,omitempty"`
	Modules     []Module       `json:"modules,omitempty"`
	Events      []HistoryEvent `json:"events"`
}

// Product returns the history of a product, or ErrNotFound.
func (s *Store) Product(ctx context.Context, serial string) (History, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return History{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // Only reads.

	p, err := scanProduct(tx.QueryRow(ctx, `SELECT `+productColumns+` FROM products WHERE serial = $1`, serial))
	if err != nil {
		return History{}, err
	}
	if p == nil {
		return History{}, ErrNotFound
	}
	h := History{Serial: p.Serial, WorkOrderID: p.WorkOrderID, Kind: p.Kind, Station: p.Station,
		Phase: p.Phase, State: p.State, Faults: p.Faults, Lot: p.Lot}

	err = tx.QueryRow(ctx, `SELECT coalesce((SELECT pack_serial FROM pack_modules WHERE module_serial = $1), '')`, serial).Scan(&h.Pack)
	if err != nil {
		return History{}, fmt.Errorf("load pack: %w", err)
	}

	rows, err := tx.Query(ctx, `
		SELECT m.serial, coalesce(m.lot, '') FROM pack_modules pm
		JOIN products m ON m.serial = pm.module_serial
		WHERE pm.pack_serial = $1 ORDER BY pm.installed_at, m.serial`, serial)
	if err != nil {
		return History{}, fmt.Errorf("load modules: %w", err)
	}
	if h.Modules, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Module]); err != nil {
		return History{}, fmt.Errorf("load modules: %w", err)
	}

	rows, err = tx.Query(ctx, `
		SELECT event_id, type, station, occurred_at, coalesce(cycle_ms, 0), coalesce(fault_code, ''),
			coalesce(lot, ''), coalesce(part_serial, '')
		FROM events WHERE serial = $1 ORDER BY occurred_at, stored_at`, serial)
	if err != nil {
		return History{}, fmt.Errorf("load events: %w", err)
	}
	if h.Events, err = pgx.CollectRows(rows, pgx.RowToStructByPos[HistoryEvent]); err != nil {
		return History{}, fmt.Errorf("load events: %w", err)
	}
	return h, nil
}

// RecallItem is a module that contains the recalled cell lot.
type RecallItem struct {
	Module      string `json:"module"`
	ModuleState string `json:"module_state"`
	WorkOrderID string `json:"work_order_id"`
	// Pack is the pack that contains the module, or "".
	Pack      string `json:"pack,omitempty"`
	PackState string `json:"pack_state,omitempty"`
}

// Recall returns all modules with the cell lot, and the packs that contain them.
func (s *Store) Recall(ctx context.Context, lot string) ([]RecallItem, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT m.serial, m.state, m.work_order_id, coalesce(p.serial, ''), coalesce(p.state, '')
		FROM products m
		LEFT JOIN pack_modules pm ON pm.module_serial = m.serial
		LEFT JOIN products p ON p.serial = pm.pack_serial
		WHERE m.lot = $1
		ORDER BY p.serial NULLS LAST, m.serial`, lot)
	if err != nil {
		return nil, fmt.Errorf("recall: %w", err)
	}
	items, err := pgx.CollectRows(rows, pgx.RowToStructByPos[RecallItem])
	if err != nil {
		return nil, fmt.Errorf("recall: %w", err)
	}
	return items, nil
}

// StationStats is the performance of one station in a time window.
type StationStats struct {
	Station string `json:"station"`
	Running bool   `json:"running"`
	// Output is the number of finished operations.
	Output     int     `json:"output"`
	Faults     int     `json:"faults"`
	FaultRate  float64 `json:"fault_rate"`
	AvgCycleMS float64 `json:"avg_cycle_ms"`
	// IdealCycleMS is the planned duration of one operation.
	IdealCycleMS float64 `json:"ideal_cycle_ms"`
	DowntimeS    float64 `json:"downtime_s"`
	OEE
}

// Stations returns the performance of each station between since and now.
func (s *Store) Stations(ctx context.Context, since, now time.Time) ([]StationStats, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // Only reads.

	stats := make(map[string]*StationStats)
	for _, name := range event.Stations {
		stats[name] = &StationStats{Station: name, Running: true}
	}

	rows, err := tx.Query(ctx, `
		SELECT station,
			count(*) FILTER (WHERE type = 'finished'),
			count(*) FILTER (WHERE type = 'fault'),
			coalesce(avg(cycle_ms) FILTER (WHERE type = 'finished'), 0)
		FROM events WHERE occurred_at >= $1 AND occurred_at <= $2
		GROUP BY station`, since, now)
	if err != nil {
		return nil, fmt.Errorf("load station counts: %w", err)
	}
	var name string
	var output, faults int
	var avg float64
	_, err = pgx.ForEachRow(rows, []any{&name, &output, &faults, &avg}, func() error {
		if st, ok := stats[name]; ok {
			st.Output, st.Faults, st.AvgCycleMS = output, faults, avg
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load station counts: %w", err)
	}

	// The state of each station at the start of the window, then each change.
	changes := make(map[string][]StateChange)
	rows, err = tx.Query(ctx, `
		SELECT station, type, $1::timestamptz FROM (
			SELECT DISTINCT ON (station) station, type FROM events
			WHERE type IN ('station_stopped', 'station_running') AND occurred_at < $1
			ORDER BY station, occurred_at DESC
		) before
		UNION ALL
		SELECT station, type, occurred_at FROM events
		WHERE type IN ('station_stopped', 'station_running') AND occurred_at >= $1 AND occurred_at <= $2
		ORDER BY 3`, since, now)
	if err != nil {
		return nil, fmt.Errorf("load station states: %w", err)
	}
	var typ string
	var at time.Time
	_, err = pgx.ForEachRow(rows, []any{&name, &typ, &at}, func() error {
		changes[name] = append(changes[name], StateChange{Running: typ == event.TypeStationRunning, At: at})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load station states: %w", err)
	}

	rows, err = tx.Query(ctx, `SELECT name, running FROM stations`)
	if err != nil {
		return nil, fmt.Errorf("load stations: %w", err)
	}
	var running bool
	_, err = pgx.ForEachRow(rows, []any{&name, &running}, func() error {
		if st, ok := stats[name]; ok {
			st.Running = running
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("load stations: %w", err)
	}

	list := make([]StationStats, 0, len(stats))
	for _, name := range event.Stations {
		st := stats[name]
		if total := st.Output + st.Faults; total > 0 {
			st.FaultRate = float64(st.Faults) / float64(total)
		}
		down := Downtime(changes[name], since, now)
		st.DowntimeS = down.Seconds()
		st.IdealCycleMS = float64(line.IdealCycle[name].Milliseconds())
		st.OEE = CalcOEE(now.Sub(since), down, line.IdealCycle[name], st.Output, st.Faults)
		list = append(list, *st)
	}
	return list, nil
}

// ProductSummary is one line in the list of recent products.
type ProductSummary struct {
	Serial      string    `json:"serial"`
	WorkOrderID string    `json:"work_order_id"`
	Kind        string    `json:"kind"`
	Station     string    `json:"station"`
	State       string    `json:"state"`
	Faults      int       `json:"faults"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// RecentProducts returns the products with the newest events first.
// kind is line.KindModule, line.KindPack or "" for both.
func (s *Store) RecentProducts(ctx context.Context, kind string, limit int) ([]ProductSummary, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT serial, work_order_id, kind, station, state, faults, updated_at FROM products
		WHERE $1 = '' OR kind = $1
		ORDER BY updated_at DESC, serial
		LIMIT $2`, kind, limit)
	if err != nil {
		return nil, fmt.Errorf("recent products: %w", err)
	}
	list, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ProductSummary])
	if err != nil {
		return nil, fmt.Errorf("recent products: %w", err)
	}
	return list, nil
}
