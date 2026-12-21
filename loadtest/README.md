# Load testing

The k6 test ([flashsale.js](flashsale.js)) drives the flash-sale flow under a
spike: reserve → checkout with a unique `Idempotency-Key` → immediate retry with
the **same** key (must not create a second order). Reserves that lose the race
return 409 (sold out) or 429 (rate-limited / waiting room full) — expected, not
errors.

**The single pass/fail invariant is `OVERSOLD UNITS = 0`, computed from the
database after the run** by [verify_oversell.sh](verify_oversell.sh), never from
HTTP counts. k6's `http_req_failed` counts 409/429 as "failed" because they are
non-2xx; those are the correct shedding responses, so no threshold is set on it.

## Run it

```bash
# target must have EVAL_ENABLED=true (the test seeds via /api/eval/setup)
BASE_URL=http://localhost:8080 STOCK=2000 USERS=500 PEAK=3000 HOLD=20s \
  k6 run loadtest/flashsale.js

# then verify oversell from the DB
PSQL="docker exec -i <pg-container> psql -U blinkut -d blinkut" \
  ./loadtest/verify_oversell.sh
```

Tunables (env): `STOCK`, `USERS`, `PEAK` (arrival iters/s), `RAMP`, `HOLD`,
`MAXVUS`, `STORE`, `PRODUCT`.

## Results

### Local benchmark — 2026-12-21

Single API instance on an Apple M-series laptop, against local Postgres 16 +
Redis 7 + Redpanda in Docker. **This is a local benchmark, not the deployed
one.** A deployed benchmark will be added under P3 and labelled separately.
Raw k6 output: [results/local-2026-12-21.txt](results/local-2026-12-21.txt).

Config: `STOCK=2000 USERS=500 PEAK=3000 RAMP=10s HOLD=20s`, per-user limits
50 rps / burst 50, waiting room max 200, max in-flight 800.

| Metric | Value |
|---|---|
| Arrival target | 3000 iterations/s |
| Achieved throughput | ~1,703 iterations/s, ~1,803 HTTP req/s (211 dropped) |
| Total HTTP requests | 72,289 |
| Reserve latency | p50 0.93ms, p95 2.84ms, p99 80ms, max 199ms |
| End-to-end request latency | p50 0.94ms, p95 48ms, p99 338ms, max 564ms |
| Successful reservations | 2,000 |
| Rejected reservations (409 sold out) | 66,288 |
| Shed (429) | 0 at this config (limits above arrival-per-user) |
| Confirmed checkouts | 2,000 |
| Idempotent replays returning the same order | 2,000 / 2,000 |
| **Oversell (from DB)** | **0** (`total=2000 available=0 reserved=0 confirmed=2000`; confirmed orders = 2000) |

The achieved rate is below the 3000/s arrival target because this is one
un-tuned instance on a laptop; the point of the run is the invariant, which
holds: under ~68k attempts against 2,000 units, exactly 2,000 sold, zero
oversell, and every idempotency retry returned the original order.

### Deployed benchmark — 2026-12-21 (Render free tier)

Against the live deployment `https://blinkut-api.onrender.com` (free web: 0.1
CPU, 512 MB, single instance, Oregon) from a cross-region client. Raw output:
[results/deployed-2026-12-21.txt](results/deployed-2026-12-21.txt).

Config: `STOCK=300 USERS=60 PEAK=150 HOLD=20s`.

| Metric | Value |
|---|---|
| Achieved throughput | ~56 HTTP req/s, ~39 iters/s (k6 dropped 2,161 — free tier can't accept the arrival rate) |
| Latency (free tier, cross-region) | reserve p95 3.7s / p99 4.9s; end-to-end p95 11.4s |
| Successful reservations | 300 (= stock) |
| Rejected (409 sold out) | 812 |
| Shed (429 rate-limit/waiting-room) | 289 |
| Idempotent replays returning same order | 300 / 300 |
| **Oversell (managed DB)** | **0** (`available=0 reserved+confirmed=300`) |
| TTL expiry (live) | reservations for uncompleted payments expired and returned stock (197 EXPIRED observed), sum still 300 |

This run proves the **invariant on the real deployment** (oversell = 0, exact
sellout, idempotency, live TTL expiry), not throughput — the free tier is not a
performance target. For throughput see the local benchmark above.

To exercise the waiting-room/429 path explicitly, lower the per-user limits
(`RESERVE_RATE`, `RESERVE_BURST`) or `WAITING_ROOM_MAX` on the target and rerun;
`biz_shed_429` will become non-zero while oversell stays 0.
