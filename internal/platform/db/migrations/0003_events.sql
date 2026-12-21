-- P1 event-driven plumbing.

-- aggregate_version lets consumers detect ordering/staleness within an aggregate.
ALTER TABLE outbox ADD COLUMN aggregate_version bigint NOT NULL DEFAULT 0;

-- The catalog projection tracks the inventory version it last applied so an
-- out-of-order delivery cannot roll the cached availability backwards.
ALTER TABLE catalog_products ADD COLUMN cached_version bigint NOT NULL DEFAULT 0;

-- Consumer-side de-duplication: at-least-once delivery, idempotent effect.
-- A (consumer, event_id) pair is processed at most once.
CREATE TABLE processed_events (
    consumer     text        NOT NULL,
    event_id     uuid        NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);

-- Dead-letter store: events a consumer could not process after its retry budget.
-- Kept in Postgres (not only a DLQ topic) so they are queryable and replayable.
CREATE TABLE dead_letter_events (
    id          bigserial   PRIMARY KEY,
    consumer    text        NOT NULL,
    event_id    uuid        NOT NULL,
    event_type  text        NOT NULL,
    payload     jsonb       NOT NULL,
    error       text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    replayed_at timestamptz
);
CREATE INDEX idx_dlq_unreplayed ON dead_letter_events (id) WHERE replayed_at IS NULL;

-- Notifications the worker has "sent". One row per source event (event_id is
-- unique) makes notification delivery idempotent under event redelivery.
CREATE TABLE notifications (
    id         bigserial   PRIMARY KEY,
    event_id   uuid        NOT NULL UNIQUE,
    kind       text        NOT NULL,
    order_id   text,
    detail     text        NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
