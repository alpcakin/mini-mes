-- +goose Up

-- The list of recent products reads the newest rows first.
CREATE INDEX products_updated_at ON products (updated_at DESC);

-- +goose Down

DROP INDEX products_updated_at;
