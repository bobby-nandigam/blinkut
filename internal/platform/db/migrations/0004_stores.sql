-- Store geography for nearest-store fulfilment (bonus feature). Coordinates are
-- plain latitude/longitude in degrees. "Nearest" is ranked by squared Euclidean
-- distance, which is monotonic with true great-circle distance over the short
-- ranges between dark stores in one city — enough to pick the nearest store that
-- has stock. A store with no row here simply never wins the distance ranking;
-- inventory correctness never depends on this table.
CREATE TABLE stores (
    store_id   text             PRIMARY KEY,
    name       text             NOT NULL DEFAULT '',
    lat        double precision NOT NULL DEFAULT 0,
    lon        double precision NOT NULL DEFAULT 0,
    updated_at timestamptz      NOT NULL DEFAULT now()
);

-- Find candidate stores for a product quickly: the nearest-store query filters
-- inventory by (product_id, available) before joining store coordinates.
CREATE INDEX idx_inventory_product_available ON inventory (product_id)
    WHERE available > 0;
