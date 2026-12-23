# Blinkut — Flash-Sale Backend

A production-minded flash-sale backend built around one hard requirement:
**overselling is impossible, even under unbounded concurrency.** PostgreSQL is
the single source of truth; correctness is enforced by database constraints and
atomic conditional writes, not by application-level checks.

> Status: **P0–P3 complete and verified, deployed live, with the event path
> (M4) running live over Redis Streams and several bonus features.**
>
> **Live:** https://blinkut-api.onrender.com (Render free tier; see
> [Deployment](#deployment) for scope and caveats). This README describes only
> what actually exists and has been tested — see
> [Implemented vs pending](#implemented-vs-pending).

## Deployment

Deployed on Render from [`render.yaml`](render.yaml): managed Postgres + Key
Value (Redis) + the API web service, all **free tier**. Migrations self-apply on
boot; the expiry worker runs in-process.

**Live-verified (2026-12-21):** `/healthz`, `/readyz`, `/api/eval/setup`, a full
reserve → checkout → async signed webhook → **CONFIRMED** flow, and idempotent
replay (same key returns the same order). A load run against the deployment
(`STORE/product flash`, stock 300) reserved **exactly 300**, shed 289 as 429,
and the managed database showed **OVERSOLD UNITS = 0** (`available=0 reserved+confirmed=300`).
Payments that did not complete under free-tier saturation had their reservations
**TTL-expire live** (197 EXPIRED, stock returned, sum still 300) — zero oversell
throughout. Raw output: [loadtest/results/deployed-2026-12-21.txt](loadtest/results/deployed-2026-12-21.txt).

**Eventing runs live on the free tier.** The event path (outbox relay, catalog
projection, notification worker) runs over **Redis Streams** on the free Redis
that already backs rate limiting and caching — no Kafka cluster required. So the
catalog read model is refreshed from events within seconds live, notifications
fire, and events can be replayed. `BROKER=kafka` switches the same code to
Redpanda. See [DEPLOY.md](DEPLOY.md) and [ARCHITECTURE.md](ARCHITECTURE.md).

**Honest caveats of the free deployment:**
- **Throughput is free-tier bound** (0.1 CPU, 512 MB, single instance, cross-
  region in this test): the deployed run sustained ~56 req/s with multi-second
  latencies and k6 dropped excess arrival — **not** representative of the design
  target. The ~3000-rps figures in [loadtest](loadtest/README.md) are the local
  benchmark, clearly labelled as such. The deployed run proves the **invariant**
  (oversell = 0), not peak throughput.
- The mock provider calls the service's own public URL for webhooks, so under
  load its self-calls compete with inbound traffic (a real external PSP would
  not); unprocessed ones resolve via reservation TTL expiry.
- **Persistence (free, no card):** Render's free *Postgres* expires after 30
  days, so the blueprint uses a free non-expiring external Postgres (**Neon**)
  via `DATABASE_URL` instead. Render's free web service and Key Value do not
  expire. See [DEPLOY.md](DEPLOY.md) — nothing expires and nothing costs money.

## Architecture summary

A modular monolith in Go: five bounded contexts, each owning its own tables and
talking to the others only through narrow interfaces. It deploys as one image
for operational simplicity, but the seams are real — no context reaches into
another's tables.

| Context | Responsibility |
|---|---|
| **catalog** | Read-model product listings (`GET /api/stores/:id/products`). Never on the reservation hot path. |
| **inventory** | Authoritative stock per `(store_id, product_id)`; reservations and their lifecycle. |
| **checkout** | The purchase saga: validate → order → pay → confirm/release. Owns idempotency and the payment webhook. |
| **payment** | Mock PSP: initiates charges, signs and delivers webhooks asynchronously. |
| **expiry worker** | Returns stock from reservations past their TTL. Runs in-process and as a standalone binary. |
| **outbox relay + consumers** | Publishes committed events to the broker (**Redis Streams** by default, Redpanda/Kafka optional); catalog-projection and notification-worker consume them idempotently. Run in-process or as `cmd/worker`. |

See [ARCHITECTURE.md](ARCHITECTURE.md) for the data model, state machines, and
failure handling, and [docs/decisions](docs/decisions) for the trade-offs.

## Correctness model (the important part)

- A reservation is a single atomic statement:
  `UPDATE inventory SET available = available - $qty ... WHERE available >= $qty`.
  No read-modify-write, so no race can oversell.
- DB `CHECK` constraints are the last line of defence:
  `available >= 0`, `reserved >= 0`, `confirmed >= 0`, and the conservation
  invariant `available + reserved + confirmed = total`. A buggy writer cannot
  drive stock negative — the transaction aborts.
- Reservation lifecycle `ACTIVE → {CONFIRMED, RELEASED, EXPIRED}` is guarded by
  status predicates in every transition, so each transition happens at most once.
- `Confirm` and `Release` are **idempotent**, which is what lets webhook
  redelivery after a crash converge instead of corrupting stock.
- Expiry uses `FOR UPDATE SKIP LOCKED`, so the worker never fights a concurrent
  confirmation and never double-restores stock.

## Prerequisites

- Go 1.26+
- Docker + Docker Compose (for Postgres and the containerised run)

## Local setup

```bash
cp .env.example .env            # adjust secrets
docker compose up --build       # Postgres + Redpanda + API on :8080, migrations auto-applied
curl localhost:8080/healthz
```

The API runs the outbox relay and both event consumers in-process. By default
(`BROKER=auto`) the event backbone is Redpanda when `KAFKA_BROKERS` is set (as in
Docker Compose) and otherwise **Redis Streams** over `REDIS_URL` — so eventing
runs with nothing more than Postgres + Redis. With neither, the core
transactional path runs with eventing disabled.

Run the API directly against a local Postgres instead:

```bash
export DATABASE_URL=postgres://blinkut:blinkut@localhost:5432/blinkut?sslmode=disable
export JWT_SECRET=dev-jwt-secret WEBHOOK_SECRET=whsec_local_dev_only EVAL_ENABLED=true
go run ./cmd/api
```

Migrations are embedded and applied on boot (`internal/platform/db/migrations`).

## Environment variables

See [.env.example](.env.example). Required: `DATABASE_URL`, `JWT_SECRET`,
`WEBHOOK_SECRET`. `EVAL_ENABLED` must be `false` in production. Secrets are read
only from the environment, never from source.

## Running the tests

Unit tests need no database. Integration and concurrency tests need Postgres and
are skipped unless `TEST_DATABASE_URL` is set.

```bash
# unit only
go test ./internal/payment/

# full suite (spin up a throwaway Postgres first)
docker run -d --name pg -e POSTGRES_PASSWORD=test -e POSTGRES_USER=test \
  -e POSTGRES_DB=blinkut_test -p 55432:5432 postgres:16-alpine
export TEST_DATABASE_URL="postgres://test:test@localhost:55432/blinkut_test?sslmode=disable"
# Set REDIS_URL to also run the Redis Streams pipeline + chaos-recovery tests:
export REDIS_URL="redis://localhost:6379/0"   # optional
go test ./...   # integration tests serialize via a Postgres advisory lock, so
                # `./...` is safe against one shared database (no -p 1 needed)
go test -race ./internal/inventory/ ./internal/checkout/ -run 'NoOversell|Concurrent'
```

CI (`.github/workflows/ci.yml`) runs build, vet, the full suite against Postgres
+ Redis service containers, and a `-race` pass on the correctness-critical paths.

## Test logins

There are no passwords — customers authenticate with a **JWT Bearer token**.
Obtain test tokens from the eval endpoint (enabled on the live link and whenever
`EVAL_ENABLED=true`); it seeds stock and returns ready-to-use users:

```bash
curl -XPOST $URL/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"product-1","stock":100,"users":3}'
# -> {"users":[{"id":"<uuid>","token":"<JWT>"}, ...]}
```

Use any returned `token` as `Authorization: Bearer <token>` for `/api/cart/reserve`,
`/api/checkout`, and `/api/orders/:id`. Internal endpoints (`/internal/*`) use the
`X-Service-Token` header instead.

## API examples

```bash
# 0. (eval only) seed stock + users, get tokens
curl -XPOST localhost:8080/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"product-1","stock":100,"users":1}'

TOKEN=...   # a token from the response

# 1. catalog
curl localhost:8080/api/stores/store-1/products

# 2. reserve -> {"reservation_id":"..."}   (409 if sold out)
curl -XPOST localhost:8080/api/cart/reserve -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"store_id":"store-1","product_id":"product-1","qty":2}'

# 3. checkout (idempotent) -> {"id":"...","status":"PAYMENT_PENDING", ...}
curl -XPOST localhost:8080/api/checkout -H "Authorization: Bearer $TOKEN" \
  -H 'Idempotency-Key: unique-key-1' -H 'Content-Type: application/json' \
  -d '{"reservation_id":"<id>"}'

# 4. order status -> becomes CONFIRMED after the async payment webhook
curl localhost:8080/api/orders/<order-id> -H "Authorization: Bearer $TOKEN"

# --- bonus endpoints ---

# 5. nearest-store reserve: fulfil from the nearest store with stock when the
#    requested one is out -> {"reservation_id","store_id","fulfilled_elsewhere"}
curl -XPOST localhost:8080/api/cart/reserve-nearest -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"store_id":"store-1","product_id":"product-1","qty":2}'

# 6. restock suggestions from sales velocity (internal; service token)
curl "localhost:8080/internal/restock?window_min=60&horizon_min=30" \
  -H "X-Service-Token: $SERVICE_TOKEN"

# 7. AI-ops copilot: "why did checkout errors spike at 20:03?" (internal)
curl "localhost:8080/internal/ai/diagnose?at=2026-12-21T20:03:00Z&window=5m" \
  -H "X-Service-Token: $SERVICE_TOKEN"
```

## Test results (actual)

Run on PostgreSQL 16, Go 1.26, Apple M-series, 2026-12-21. Reproduce with the
commands above.

**Concurrency — no oversell (unit-level, `TestNoOversell`):**
`stock=100`, `1000` concurrent single-unit reservations →
`200 OK = 100`, `409 = 900`, final `available=0 reserved=100`, conservation holds.
Clean under `-race`.

**Concurrency — no oversell (HTTP-level, live server):**
`stock=50`, `400` concurrent `POST /api/cart/reserve` →
`HTTP 200 = 50`, `HTTP 409 = 350`, `0` other. Final DB:
`total=50 available=0 reserved=50 confirmed=0`, **oversell = 0**, invariants hold.

**Saga / idempotency / webhooks (all passing):**
idempotent checkout (same key replays original, incl. after CONFIRMED),
key reuse with different payload → 409, concurrent checkout on one reservation →
exactly one order + one charge, webhook success → CONFIRMED, duplicate webhook →
confirmed once, webhook failure → released + PAYMENT_FAILED, bad signature → 400,
payment captured for a lapsed reservation → CANCELLED (refund flagged).

**Signature verification:** valid/tampered/wrong-secret/stale-timestamp/
malformed-header cases all pass; constant-time comparison; freshness window 5m.

**Event pipeline (P1, against real Redpanda + live API):**
a checkout produced 6 events (InventoryReserved/Confirmed, OrderCreated/Confirmed,
PaymentInitiated/Succeeded), **all 6 published, 0 pending** (relay working);
catalog `available_cached` converged from 100 → 90 via the InventoryConfirmed
projection; one `order_confirmed` notification recorded; both consumer groups
deduped all 6 events. End-to-end broker test (`internal/pipeline`) passes,
including out-of-order projection guard and idempotent redelivery.

**Load test (P2, local benchmark — full `k6` output in `loadtest/results/`):**
flash-sale spike, `STOCK=2000`, 500 users, arrival target 3000 iter/s, against a
single API instance + local Postgres/Redis/Redpanda. Achieved ~1,700 iters/s
(~1,800 HTTP req/s), reserve p50 0.93ms / p95 2.84ms / p99 80ms, end-to-end p50
0.94ms / p95 48ms / p99 338ms. Of ~68k attempts: **2,000 reserved, 2,000
confirmed, 2,000/2,000 idempotent replays returned the original order, 66,288
shed as 409**. **Oversell from DB state = 0** (`available=0 reserved=0
confirmed=2000`). Live per-user rate limiting also verified (90 rapid reserves →
55 OK, 35× `429` with `Retry-After`). This is a local benchmark; a deployed one
is added once the Render deployment is applied.

**Observability + AI-ops (P3, live-verified):** `/metrics` scraped by a real
Prometheus (target healthy, `blinkut_payments_total{result="failed"}` queryable);
Grafana dashboard provisioned. The AI copilot, asked after an induced
payment-failure spike, correctly reported `payment_failures=8` (baseline 0) with
a suggested fix and a `medium` confidence, returned "insufficient evidence" for a
quiet window, and 401s without the service token.

## Implemented vs pending

**Implemented & tested (P0):**
- Atomic no-oversell reservation; DB-enforced invariants.
- Reservation TTL + expiry worker (in-process and standalone).
- Reservation state machine with idempotent confirm/release.
- Checkout saga with `Idempotency-Key`, one-order-per-reservation.
- Signed payment webhook (HMAC-SHA256, raw body, timestamp freshness).
- Mock payment provider with async delivery, delay and duplicate simulation.
- Compensation (release + cancel on payment failure / lapsed reservation).
- JWT auth for customers, service-token guard for internal endpoints.
- Eval setup endpoint (gated by `EVAL_ENABLED`).
- Catalog read model (served from its own table, off the hot path).
- Docker Compose, embedded migrations, health/readiness.
- **Transactional outbox** (events committed with business state) + relay to the
  broker. Backbone is **Redis Streams** by default (runs on free Redis) or
  Redpanda/Kafka via `BROKER=kafka` — same consumer code either way.
- **Idempotent consumers** (consumer-side dedup) — catalog projection + notification worker.
- **Event replay** from the outbox and **dead-letter** store with safe replay.
- **Crash recovery (chaos test, G1):** a consumer killed mid-flow recovers its
  unacked events and converges the read model exactly-once (Redis Streams PEL +
  XAUTOCLAIM); see `internal/pipeline/redis_pipeline_test.go`.
- Standalone `cmd/worker` (relay + consumers) and `cmd/expiry-worker`.
- Documented event catalogue with accurate delivery guarantees (see `docs/events`).
- **Per-user/per-IP rate limiting** (Redis token bucket, fails open).
- **Waiting room**: self-healing per-product concurrency admission (sheds 429).
- **Backpressure**: bounded in-flight requests shed with 429 + Retry-After.
- **Catalog caching** in Redis with TTL + event-driven invalidation.
- **k6 load test** with oversell verified from DB state (see `loadtest`).
- **Structured JSON logs** (service, operation, status, duration, correlation_id).
- **Prometheus RED + business metrics** at `/metrics`; **Grafana dashboard**
  (`docker compose --profile observability up`).
- **AI-ops copilot** (`GET /internal/ai/diagnose`): evidence-based, correlates
  request errors with payment/DLQ/cancellation signals; says "insufficient
  evidence" when nothing stands out; never fabricates. Off the transaction path.
- **OpenAPI** contract (`openapi.yaml`) and **Render blueprint** (`render.yaml` + `DEPLOY.md`).
- **Kubernetes + Helm** manifests (`deploy/k8s`, `deploy/helm/blinkut`) with
  probes, CPU HPA and an optional dedicated worker; **CI** + **keep-warm** GitHub
  Actions (`.github/workflows`).

**Bonus features:**
- **Nearest-store fulfilment** (`POST /api/cart/reserve-nearest`): when the
  requested store is out, reserve from the nearest store with stock and report
  which store fulfilled it — still oversell-safe (atomic reserve per candidate).
- **Restock suggestions** (`GET /internal/restock`): projects confirmed-order
  velocity against current stock to flag what will sell out and how much to reorder.
- **Dead-letter queue + replay tool** (`GET/POST /internal/dlq*`).

- **Live deployment** on Render (free tier), full system — including the
  event-driven read-model sync over Redis Streams — verified against the managed
  database. See [Deployment](#deployment).

**Pending / caveats:**
- Peak throughput is bounded by the free tier, not the design (see Deployment).
  Everything runs free and persistent, eventing included.

## AI usage log

AI tool: **Claude Code (Opus 4.8)**, used as a pair programmer throughout. The
author directs the design, reviews every change, and must be able to explain
every line (per the Round-2 rules).

| Area | How AI was used | Human ownership |
|---|---|---|
| Architecture & data model | Drafted options; chose modular monolith + Postgres-authority | Design decisions, trade-offs reviewed and owned |
| Concurrency / no-oversell | Implemented atomic SQL + CHECK constraints | Invariants specified and verified by the author |
| Saga, idempotency, webhook | Implemented against the spec contracts | Logic reviewed line-by-line; one ordering bug caught in review |
| Tests & load test | Wrote unit/integration/concurrency/k6 + chaos-recovery | Author ran them; **no result is fabricated** |
| Event backbone (Redis Streams) | Implemented broker-agnostic consumer, Streams publisher/reader with PEL recovery | Ordering/at-least-once semantics specified and verified live by the author |
| Bonus (nearest-store, restock, k8s/Helm) | Implemented features + manifests | Reviewed line-by-line; behaviour verified locally |
| Docs & deploy | Drafted README/ARCHITECTURE/render.yaml | Verified against the live link |

Guarantees: no test result, benchmark, or deployment claim here is invented —
each was produced by running the code (see `loadtest/results/` for raw k6
output). Nothing was shipped that the author cannot explain.
