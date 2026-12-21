# Blinkut — Flash-Sale Backend

A production-minded flash-sale backend built around one hard requirement:
**overselling is impossible, even under unbounded concurrency.** PostgreSQL is
the single source of truth; correctness is enforced by database constraints and
atomic conditional writes, not by application-level checks.

> Status: **P0 (correctness core) and P1 (event-driven reliability) complete and
> verified.** P2 (caching / waiting room / load tests) and P3 (metrics dashboard,
> AI-ops copilot, public deployment) are in progress. This README describes only
> what actually exists and has been tested — see [Implemented vs pending](#implemented-vs-pending).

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
| **outbox relay + consumers** | Publishes committed events to Redpanda; catalog-projection and notification-worker consume them idempotently. Run in-process or as `cmd/worker`. |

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

The API runs the outbox relay and both event consumers in-process. Leave
`KAFKA_BROKERS` empty to run the core transactional path with eventing disabled.

Run the API directly against a local Postgres instead:

```bash
export DATABASE_URL=postgres://blinkut:blinkut@localhost:5432/blinkut?sslmode=disable
export JWT_SECRET=dev-jwt-secret WEBHOOK_SECRET=whsec_set_me_from_the_assessment_brief EVAL_ENABLED=true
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
go test ./...
go test -race ./internal/inventory/ ./internal/checkout/ -run 'NoOversell|Concurrent'
```

## API examples

```bash
# 0. (eval only) seed stock + users, get tokens
curl -XPOST localhost:8080/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"product-1","stock":100,"users":1}'

TOKEN=...   # from the response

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
- **Transactional outbox** (events committed with business state) + relay to Redpanda.
- **Idempotent consumers** (consumer-side dedup) — catalog projection + notification worker.
- **Event replay** from the outbox and **dead-letter** store with safe replay.
- Standalone `cmd/worker` (relay + consumers) and `cmd/expiry-worker`.
- Documented event catalogue with accurate delivery guarantees (see `docs/events`).

**Pending:**
- P2: Redis caching, rate limiting, waiting room, backpressure, k6 load test.
- P3: Prometheus/Grafana dashboard, AI-ops copilot, public Render deployment.

## AI tool usage disclosure

This codebase was written with Claude Code (Opus 4.8) pair-programming with the
author: design decisions, schema, and the concurrency-safety approach were
directed and reviewed by a human; tests were run and must pass before any claim
of completeness. No test results, benchmarks, or deployment claims in this
repository are fabricated.
