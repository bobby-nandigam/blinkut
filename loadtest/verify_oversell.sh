#!/usr/bin/env bash
# Computes oversell from the ACTUAL final database state, not HTTP counts.
# Oversell = confirmed + reserved - total, when positive (units promised beyond
# stock). The invariants must also hold. Usage:
#   PSQL="docker exec -i blinkut-pg psql -U blinkut -d blinkut" \
#   STORE=store-1 PRODUCT=product-1 ./loadtest/verify_oversell.sh
set -euo pipefail

STORE="${STORE:-store-1}"
PRODUCT="${PRODUCT:-product-1}"
PSQL="${PSQL:-psql "$DATABASE_URL"}"

echo "== Inventory final state =="
$PSQL -c "SELECT store_id, product_id, total, available, reserved, confirmed,
                 (available+reserved+confirmed) AS sum
            FROM inventory WHERE store_id='$STORE' AND product_id='$PRODUCT'"

echo "== Orders by status =="
$PSQL -c "SELECT status, count(*) FROM orders GROUP BY status ORDER BY 1"

echo "== Oversell check (from DB state) =="
$PSQL -t -c "
SELECT CASE
  WHEN available < 0 OR reserved < 0 OR confirmed < 0 THEN 'FAIL: negative stock'
  WHEN (available+reserved+confirmed) <> total THEN 'FAIL: conservation broken'
  WHEN (confirmed + reserved) > total THEN 'FAIL: OVERSOLD by ' || ((confirmed+reserved)-total)
  ELSE 'PASS: OVERSOLD UNITS = 0'
END
FROM inventory WHERE store_id='$STORE' AND product_id='$PRODUCT'"

echo "== Confirmed orders vs confirmed units (must match) =="
$PSQL -t -c "
SELECT 'confirmed_units=' || COALESCE((SELECT confirmed FROM inventory WHERE store_id='$STORE' AND product_id='$PRODUCT'),0)
    || '  confirmed_orders_qty=' || COALESCE((SELECT sum(qty) FROM orders WHERE status='CONFIRMED' AND store_id='$STORE' AND product_id='$PRODUCT'),0)"
