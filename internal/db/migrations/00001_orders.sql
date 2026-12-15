-- +goose Up
CREATE TABLE products (
    id       TEXT PRIMARY KEY,
    name     TEXT NOT NULL,
    amount   BIGINT NOT NULL CHECK (amount > 0),
    currency TEXT NOT NULL
);

INSERT INTO products (id, name, amount, currency) VALUES
    ('starlight-60-gems',   'Starlight 60 Gems',   15000,  'IDR'),
    ('starlight-300-gems',  'Starlight 300 Gems',  70000,  'IDR'),
    ('ironvale-1000-coins', 'Ironvale 1000 Coins', 150000, 'IDR');

CREATE TABLE orders (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    product_id   TEXT NOT NULL REFERENCES products (id),
    player_id    TEXT NOT NULL,
    amount       BIGINT NOT NULL CHECK (amount > 0),
    currency     TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN
        ('pending','paid','payment_failed','fulfilling','delivered','refunding','refunded')),
    payment_id   TEXT,
    payment_url  TEXT,
    voucher_code TEXT,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_transitions (
    from_status TEXT NOT NULL,
    to_status   TEXT NOT NULL,
    PRIMARY KEY (from_status, to_status)
);

INSERT INTO order_transitions (from_status, to_status) VALUES
    ('pending','paid'),
    ('pending','payment_failed'),
    ('paid','fulfilling'),
    ('fulfilling','delivered'),
    ('fulfilling','refunding'),
    ('refunding','refunded');

-- +goose StatementBegin
CREATE FUNCTION orders_enforce_transition() RETURNS trigger AS $$
BEGIN
    IF NEW.status IS DISTINCT FROM OLD.status AND NOT EXISTS (
        SELECT 1 FROM order_transitions
        WHERE from_status = OLD.status AND to_status = NEW.status
    ) THEN
        RAISE EXCEPTION 'illegal transition % -> %', OLD.status, NEW.status;
    END IF;
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER orders_status_transition
    BEFORE UPDATE OF status ON orders
    FOR EACH ROW EXECUTE FUNCTION orders_enforce_transition();

-- +goose Down
DROP TABLE orders;
DROP FUNCTION orders_enforce_transition();
DROP TABLE order_transitions;
DROP TABLE products;
