-- Blinkut P0 schema. PostgreSQL is the single source of truth for inventory
-- correctness. The CHECK constraints below are the last line of defence against
-- overselling: even a buggy application cannot drive stock negative.

-- gen_random_uuid() is built in since PostgreSQL 13; no extension required.

-- ---------------------------------------------------------------------------
-- Inventory: authoritative stock per (store_id, product_id).
-- ---------------------------------------------------------------------------
CREATE TABLE inventory (
    store_id   text    NOT NULL,
    product_id text    NOT NULL,
    total      integer NOT NULL,
    available  integer NOT NULL,
    reserved   integer NOT NULL DEFAULT 0,
    confirmed  integer NOT NULL DEFAULT 0,
    version    bigint  NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id),
    CONSTRAINT inv_available_nonneg CHECK (available >= 0),
    CONSTRAINT inv_reserved_nonneg  CHECK (reserved  >= 0),
    CONSTRAINT inv_confirmed_nonneg CHECK (confirmed >= 0),
    CONSTRAINT inv_total_nonneg     CHECK (total >= 0),
    -- The conservation invariant: no unit is ever created or lost.
    CONSTRAINT inv_conservation CHECK (available + reserved + confirmed = total)
);

-- ---------------------------------------------------------------------------
-- Reservations: lifecycle ACTIVE -> {CONFIRMED, RELEASED, EXPIRED}.
-- ---------------------------------------------------------------------------
CREATE TABLE reservations (
    id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    store_id   text        NOT NULL,
    product_id text        NOT NULL,
    qty        integer     NOT NULL CHECK (qty > 0),
    status     text        NOT NULL CHECK (status IN ('ACTIVE','CONFIRMED','RELEASED','EXPIRED')),
    user_id    text,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    FOREIGN KEY (store_id, product_id) REFERENCES inventory(store_id, product_id)
);

-- Expiry worker scans only ACTIVE rows past their deadline.
CREATE INDEX idx_reservations_expiry
    ON reservations (expires_at)
    WHERE status = 'ACTIVE';

CREATE INDEX idx_reservations_user ON reservations (user_id);

-- ---------------------------------------------------------------------------
-- Orders: checkout saga state machine.
--   CREATED -> PAYMENT_PENDING -> CONFIRMED
--   PAYMENT_PENDING -> PAYMENT_FAILED
--   PAYMENT_PENDING -> CANCELLED
-- ---------------------------------------------------------------------------
CREATE TABLE orders (
    id             uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    reservation_id uuid        NOT NULL REFERENCES reservations(id),
    store_id       text        NOT NULL,
    product_id     text        NOT NULL,
    qty            integer     NOT NULL CHECK (qty > 0),
    user_id        text,
    status         text        NOT NULL CHECK (status IN
                       ('CREATED','PAYMENT_PENDING','CONFIRMED','PAYMENT_FAILED','CANCELLED')),
    amount_cents   bigint      NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL DEFAULT now(),
    updated_at     timestamptz NOT NULL DEFAULT now()
);

-- A reservation maps to at most one order. This is what makes a retried
-- checkout (same reservation, new idempotency key) safe at the DB layer.
CREATE UNIQUE INDEX uniq_orders_reservation ON orders (reservation_id);
CREATE INDEX idx_orders_user ON orders (user_id);

-- ---------------------------------------------------------------------------
-- Idempotency keys for POST /api/checkout.
-- ---------------------------------------------------------------------------
CREATE TABLE idempotency_keys (
    key           text        PRIMARY KEY,
    request_hash  text        NOT NULL,
    order_id      uuid        REFERENCES orders(id),
    response_code integer,
    response_body jsonb,
    created_at    timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Payments: one provider charge per order attempt.
-- ---------------------------------------------------------------------------
CREATE TABLE payments (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id     uuid        NOT NULL REFERENCES orders(id),
    provider_ref text        NOT NULL,
    status       text        NOT NULL CHECK (status IN ('INITIATED','SUCCEEDED','FAILED')),
    amount_cents bigint      NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX uniq_payments_provider_ref ON payments (provider_ref);
CREATE INDEX idx_payments_order ON payments (order_id);

-- ---------------------------------------------------------------------------
-- Webhook de-duplication: at-least-once delivery, idempotent effect.
-- ---------------------------------------------------------------------------
CREATE TABLE processed_webhooks (
    event_id    text        PRIMARY KEY,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- Transactional outbox (publisher implemented in P1; table lives here so
-- business writes and event writes commit together from day one).
-- ---------------------------------------------------------------------------
CREATE TABLE outbox (
    id            bigserial   PRIMARY KEY,
    event_id      uuid        NOT NULL UNIQUE,
    event_type    text        NOT NULL,
    event_version integer     NOT NULL DEFAULT 1,
    aggregate_id  text        NOT NULL,
    partition_key text        NOT NULL,
    correlation_id text,
    causation_id   text,
    payload       jsonb       NOT NULL,
    occurred_at   timestamptz NOT NULL DEFAULT now(),
    published_at  timestamptz
);
CREATE INDEX idx_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- ---------------------------------------------------------------------------
-- Users for authentication / eval setup.
-- ---------------------------------------------------------------------------
CREATE TABLE users (
    id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    created_at timestamptz NOT NULL DEFAULT now()
);
