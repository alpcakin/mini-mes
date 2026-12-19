-- +goose Up

-- The order system sends the recipe with the order.
ALTER TABLE work_orders ADD COLUMN modules_per_pack integer CHECK (modules_per_pack > 0);

ALTER TABLE products
    ADD COLUMN kind   text    NOT NULL DEFAULT 'module' CHECK (kind IN ('module', 'pack')),
    -- 'started' while the operation at the station runs, then 'done'.
    ADD COLUMN phase  text    NOT NULL DEFAULT 'done' CHECK (phase IN ('started', 'done')),
    ADD COLUMN faults integer NOT NULL DEFAULT 0,
    -- The cell lot inside a module.
    ADD COLUMN lot    text,
    -- The number of modules inside a pack.
    ADD COLUMN modules integer NOT NULL DEFAULT 0;
ALTER TABLE products DROP CONSTRAINT products_state_check;
ALTER TABLE products ADD CONSTRAINT products_state_check
    CHECK (state IN ('on_line', 'rework', 'finished', 'scrap'));
ALTER TABLE products ALTER COLUMN kind DROP DEFAULT, ALTER COLUMN phase DROP DEFAULT;
CREATE INDEX products_lot ON products (lot) WHERE lot IS NOT NULL;

-- The modules inside each pack. A module goes into one pack only.
CREATE TABLE pack_modules (
    module_serial text PRIMARY KEY REFERENCES products (serial),
    pack_serial   text NOT NULL REFERENCES products (serial),
    installed_at  timestamptz NOT NULL
);
CREATE INDEX pack_modules_pack ON pack_modules (pack_serial);

-- Station events have no product and no work order.
ALTER TABLE events
    ALTER COLUMN work_order_id DROP NOT NULL,
    ALTER COLUMN serial DROP NOT NULL,
    ADD COLUMN cycle_ms    bigint,
    ADD COLUMN fault_code  text,
    ADD COLUMN lot         text,
    ADD COLUMN part_serial text;
CREATE INDEX events_station ON events (station, occurred_at);

-- The newest known state of each station.
CREATE TABLE stations (
    name       text PRIMARY KEY,
    running    boolean NOT NULL,
    updated_at timestamptz NOT NULL
);

-- Production reports for the order system. The processor writes a report in
-- the same transaction as the event. A sender reads the table and sends the
-- reports, so no report is lost while the order system is down.
CREATE TABLE outbox (
    id            bigserial PRIMARY KEY,
    -- The order system uses it to ignore a report that it already has.
    report_id     text NOT NULL UNIQUE,
    work_order_id text NOT NULL REFERENCES work_orders (id),
    serial        text NOT NULL REFERENCES products (serial),
    result        text NOT NULL CHECK (result IN ('finished', 'scrap')),
    occurred_at   timestamptz NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now(),
    attempts      integer NOT NULL DEFAULT 0,
    last_error    text,
    sent_at       timestamptz
);
CREATE INDEX outbox_unsent ON outbox (id) WHERE sent_at IS NULL;

-- +goose Down

DROP TABLE outbox;
DROP TABLE stations;
DROP INDEX events_station;
ALTER TABLE events DROP COLUMN cycle_ms, DROP COLUMN fault_code, DROP COLUMN lot, DROP COLUMN part_serial;
DROP TABLE pack_modules;
DROP INDEX products_lot;
ALTER TABLE products DROP CONSTRAINT products_state_check;
ALTER TABLE products DROP COLUMN kind, DROP COLUMN phase, DROP COLUMN faults, DROP COLUMN lot, DROP COLUMN modules;
ALTER TABLE products ADD CONSTRAINT products_state_check CHECK (state IN ('on_line', 'finished', 'scrap'));
ALTER TABLE work_orders DROP COLUMN modules_per_pack;
