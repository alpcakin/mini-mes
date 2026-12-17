-- +goose Up

CREATE TABLE work_orders (
    id               text PRIMARY KEY,
    -- Empty until the order system sends the order.
    planned_quantity integer CHECK (planned_quantity > 0),
    created_at       timestamptz NOT NULL DEFAULT now()
);

-- The current state of each module or pack.
CREATE TABLE products (
    serial        text PRIMARY KEY,
    work_order_id text NOT NULL REFERENCES work_orders (id),
    -- The station that sent the last event.
    station       text NOT NULL,
    state         text NOT NULL CHECK (state IN ('on_line', 'finished', 'scrap')),
    -- The time of the last event.
    updated_at    timestamptz NOT NULL
);

CREATE INDEX products_work_order_id ON products (work_order_id);

-- The history. Rows are added but not changed.
CREATE TABLE events (
    -- The primary key makes a repeated event count only once.
    event_id      text PRIMARY KEY,
    type          text NOT NULL,
    work_order_id text NOT NULL REFERENCES work_orders (id),
    station       text NOT NULL,
    serial        text NOT NULL REFERENCES products (serial),
    occurred_at   timestamptz NOT NULL,
    stored_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX events_serial ON events (serial, occurred_at);

-- +goose Down

DROP TABLE events;
DROP TABLE products;
DROP TABLE work_orders;
