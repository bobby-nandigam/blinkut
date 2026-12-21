-- Catalog read model. This is a denormalised projection the Catalog service
-- serves from; it is updated asynchronously from inventory events (P1) and is
-- explicitly NOT the source of truth for stock. available_cached is advisory.
CREATE TABLE catalog_products (
    store_id        text        NOT NULL,
    product_id      text        NOT NULL,
    name            text        NOT NULL,
    price_cents     bigint      NOT NULL,
    available_cached integer    NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (store_id, product_id)
);

CREATE INDEX idx_catalog_store ON catalog_products (store_id);
