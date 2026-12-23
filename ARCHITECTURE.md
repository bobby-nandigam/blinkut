# Architecture

Blinkut is a modular monolith in Go. Each bounded context owns its tables and is
reachable from others only through a Go interface. It ships as one container for
operational simplicity; the context boundaries are enforced in code, not folklore.

## System

```mermaid
flowchart LR
    client([Client])
    subgraph api[API process]
      cat[Catalog]
      inv[Inventory]
      co[Checkout saga]
      pay[Payment mock]
      exp[Expiry worker]
    end
    pg[(PostgreSQL\nsource of truth)]

    client -->|GET products| cat
    client -->|POST reserve| inv
    client -->|POST checkout| co
    client -->|GET order| co
    co -->|confirm/release| inv
    co -->|initiate| pay
    pay -. signed webhook .-> co
    exp -->|expire + restore| inv
    cat --> pg
    inv --> pg
    co --> pg
    pay --> pg
    exp --> pg
```

The payment webhook is drawn dotted because it is an out-of-band callback: the
mock provider POSTs back to `/api/payments/webhook` after a delay, exactly like a
real PSP. Checkout never assumes payment completed just because it was initiated.

## Database ownership

| Table | Owner | Notes |
|---|---|---|
| `inventory` | inventory | Conservation `CHECK` + non-negative `CHECK`s |
| `reservations` | inventory | Lifecycle, `expires_at`, partial index on ACTIVE |
| `orders` | checkout | `UNIQUE(reservation_id)` → one order per reservation |
| `idempotency_keys` | checkout | PK on key is the concurrency gate |
| `payments` | payment | `UNIQUE(provider_ref)` |
| `processed_webhooks` | checkout | Event-id dedup |
| `outbox` | shared write, publisher owns | P1 |
| `catalog_products` | catalog | Read model; advisory availability |
| `users` | eval/auth | |

## Data model

```mermaid
erDiagram
    inventory ||--o{ reservations : "has"
    reservations ||--o| orders : "becomes"
    orders ||--o{ payments : "charged by"
    inventory {
      text store_id PK
      text product_id PK
      int total
      int available
      int reserved
      int confirmed
    }
    reservations {
      uuid id PK
      text status
      int qty
      timestamptz expires_at
    }
    orders {
      uuid id PK
      uuid reservation_id UK
      text status
      bigint amount_cents
    }
    payments {
      uuid id PK
      text provider_ref UK
      text status
    }
```

## Reservation state machine

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: reserve (available -= qty)
    ACTIVE --> CONFIRMED: payment ok (reserved→confirmed)
    ACTIVE --> RELEASED: payment failed (reserved→available)
    ACTIVE --> EXPIRED: TTL lapsed (reserved→available)
    CONFIRMED --> [*]
    RELEASED --> [*]
    EXPIRED --> [*]
```

Every transition is a guarded `UPDATE ... WHERE status = 'ACTIVE' ...`, so it
fires at most once. `Confirm`/`Release` treat an already-terminal reservation as
an idempotent success (needed for webhook redelivery); only genuinely
incompatible transitions return `ErrNotReservable`.

## Order state machine

```
CREATED ─► PAYMENT_PENDING ─► CONFIRMED
                 │
                 ├─► PAYMENT_FAILED
                 └─► CANCELLED        (compensation: payment unavailable,
                                       or payment captured after TTL lapse)
```

`TransitionOrder` only moves from an explicit allowed-from set, so invalid or
duplicate transitions are rejected at the DB.

## Checkout saga

```mermaid
sequenceDiagram
    participant C as Client
    participant CO as Checkout
    participant I as Inventory
    participant P as Payment
    C->>CO: POST /checkout (Idempotency-Key)
    CO->>CO: claim idempotency key
    alt key replay
        CO-->>C: original order (stored response)
    else new
        CO->>I: get reservation (must be ACTIVE, owned)
        CO->>CO: create order (UNIQUE reservation_id) → PAYMENT_PENDING
        CO->>P: initiate charge
        alt initiate fails
            CO->>I: release reservation (compensate)
            CO->>CO: order → CANCELLED
            CO-->>C: 502
        else ok
            CO-->>C: 201 order PAYMENT_PENDING
        end
    end
    Note over P,CO: later, out of band
    P-->>CO: POST /payments/webhook (signed)
    CO->>CO: verify sig, dedup event_id
    alt SUCCEEDED
        CO->>I: confirm reservation
        alt reservation lapsed
            CO->>CO: order → CANCELLED (flag refund)
        else
            CO->>CO: order → CONFIRMED
        end
    else FAILED
        CO->>I: release reservation
        CO->>CO: order → PAYMENT_FAILED
    end
```

## Consistency guarantees

- **No oversell:** atomic conditional decrement + DB `CHECK`s. Proven by
  concurrency tests (unit and HTTP) — see README test results.
- **Exactly-once effects, not exactly-once delivery:** webhooks are at-least-once;
  idempotent effects (status-guarded transitions, `processed_webhooks` dedup,
  idempotent confirm/release) make reprocessing safe.
- **One order / one charge per reservation:** `UNIQUE(reservation_id)` +
  idempotency key.
- **Crash safety:** effects are applied before the event is marked processed, and
  every effect is idempotent, so redelivery after a crash converges.

## Failure handling

| Failure | Behaviour |
|---|---|
| Payment provider unavailable at initiate | Release reservation, cancel order, 502 |
| Payment delayed past reservation TTL | Confirm rejected; order CANCELLED, refund flagged |
| Duplicate webhook | Deduped by `event_id`; effects idempotent |
| Invalid webhook signature | 400, nothing applied, no detail leaked |
| Retried checkout | Idempotency-Key replays original result |
| Service restart mid-flight | Reservation TTL frees stock; idempotent webhook reprocessing |

## Event flow & transactional outbox (P1)

Business state and the event describing it are written in **one** transaction:
every state-changing repo method calls `outbox.Insert(tx, ...)` before commit.
A relay then publishes committed-but-unpublished events to the broker and marks
them published — never "update state and publish" as two operations that can
diverge.

```mermaid
flowchart LR
    tx["business tx\n(state + outbox row)"] --> pg[(outbox table)]
    pg --> relay[outbox relay\nSKIP LOCKED, id order]
    relay --> rp{{broker\nRedis Streams / Redpanda}}
    rp --> cat[catalog-projection\ngroup]
    rp --> notif[notification-worker\ngroup]
    cat --> rm[(catalog_products\navailable_cached)]
    notif --> nt[(notifications)]
    cat -. dedup/DLQ .-> pe[(processed_events /\ndead_letter_events)]
    notif -. dedup/DLQ .-> pe
```

- **Broker-agnostic backbone:** the relay depends on `outbox.Publisher` and
  consumers on `consumer.Source`, not on any broker type. Two adapters implement
  them — **Redis Streams** (`internal/redisstream`, the default and what runs on
  the free deployment) and **Kafka/Redpanda** (`internal/broker`). `BROKER`
  selects at boot; no consumer code changes.
- **Partitioning/ordering:** with Kafka the key = aggregate (`store:product` or
  `order:<id>`) pins an aggregate's events to one partition. With Redis Streams a
  single stream is a total order, so per-aggregate order is preserved a fortiori;
  the version-guarded projection keeps it correct even if several consumers
  interleave.
- **Delivery:** at-least-once; effects are idempotent (consumer dedup via
  `processed_events`, version-guarded projection, `UNIQUE(event_id)` notifications).
- **Crash recovery:** a Redis Streams entry read by a consumer sits in its
  Pending Entries List until `XACK`, which the runner calls only after the effect
  is durable. A consumer that dies mid-flow recovers its own PEL on restart, and
  a dead peer's entries are reclaimed via `XAUTOCLAIM` after an idle grace. The
  chaos test (`internal/pipeline/redis_pipeline_test.go`) kills a consumer with
  messages delivered-but-unacked and asserts exactly-once convergence.
- **Failure/replay:** publish failure leaves rows unpublished for the next tick;
  a handler that exhausts its retry budget is written to `dead_letter_events`.
  `POST /internal/replay` re-publishes history; `POST /internal/dlq/replay`
  re-drives dead letters. See [docs/events](docs/events/README.md).

## Caching & spike protection (P2)

Catalog is served from its own read-model table, refreshed asynchronously from
inventory events; it is explicitly not authoritative for stock. A Redis cache
(TTL + event-driven invalidation) sits in front of listings. Reservation always
re-checks PostgreSQL — Redis is never in the correctness path.

Spike protection, all Redis-backed and all **fail-open** (a Redis blip degrades
protection but never blocks a sale or risks oversell, which Postgres still
guarantees):

- **Rate limiting** — token bucket per user (reserve, checkout) and per IP,
  atomic via a Lua script so it is correct across instances. 429 + Retry-After.
- **Waiting room** — a self-healing sliding-window concurrency gate per product
  (sorted set keyed by product, members expire by hold-TTL) bounds concurrent
  reservation attempts on a hot row. One request = one slot; stale holders are
  reclaimed automatically. Shed with 429.
- **Backpressure** — an in-flight semaphore (outermost middleware) sheds excess
  load with 429 before it can exhaust the DB pool.

Verified by a k6 spike with oversell checked against the database — see
[loadtest](loadtest/README.md): 2,000 units, ~68k attempts, 0 oversell.

## Observability & AI-ops (P3)

- **Logs:** structured JSON per request (service, operation = matched route,
  status, duration, request_id, correlation_id). An inbound `X-Correlation-Id`
  is propagated; otherwise one is minted and echoed back.
- **Metrics:** Prometheus at `/metrics` — RED (`blinkut_http_requests_total`,
  `blinkut_http_request_duration_seconds`) plus business metrics (reservations by
  result, active reservations, expired, payments by result, checkout outcomes,
  order-confirmation latency). The metrics middleware wraps the router so it can
  label by matched route, not raw path. Grafana dashboard in `deploy/grafana`.
- **AI-ops copilot** (`GET /internal/ai/diagnose`, service-token guarded): a
  deterministic correlation engine, **not** an LLM and **not** on the checkout
  path. It takes a timestamp + window, compares against the preceding baseline
  window, and correlates in-memory request-error samples with durable signals
  (payment failures, dead letters, cancellations). It reports evidence
  (counts, sample correlation_ids), a likely cause, a suggested next step, and a
  confidence — or explicitly "insufficient evidence". It never fabricates. The
  honest framing: it surfaces grounded evidence a human or an LLM can reason over.

## Scaling limitations & trade-offs

- A single `(store_id, product_id)` row is a serialization point under extreme
  contention. This is deliberate: it is the price of zero oversell. Hot products
  are gated by the waiting room (P2) to bound concurrent writers.
- Modular monolith over microservices: fewer moving parts for this scope; the
  interface seams allow later extraction. See [docs/decisions/0001](docs/decisions/0001-modular-monolith.md).
- In-process expiry worker by default; can be scaled out as a separate binary
  because `ExpireDue` is safe to run concurrently.
- Redis Streams has no per-key partitions, so ordering comes from one totally
  ordered stream rather than N partitions. For this workload that is ample; a
  Kafka backbone (`BROKER=kafka`) gives partitioned parallelism if ever needed.

## Bonus features

- **Nearest-store fulfilment** (`POST /api/cart/reserve-nearest`): a `stores`
  table holds coordinates; when the requested store is out, candidates are ranked
  by distance and reserved at in order. The ranking only *orders* attempts — the
  same atomic conditional reserve guards each one, so a stale ranking can never
  oversell. The mandated `POST /api/cart/reserve` contract is untouched.
- **Restock suggestions** (`GET /internal/restock`): projects confirmed-order
  velocity over a window against current stock to estimate time-to-stockout and a
  reorder quantity for a horizon. Read-only, off the hot path.
- **Kubernetes/Helm** (`deploy/k8s`, `deploy/helm/blinkut`): API Deployment with
  probes and a CPU HPA, plus an optional dedicated event worker.
