# Event catalogue

All events share one envelope and are published to a single topic
(`blinkut.events`) keyed by `partition_key`, so events for one aggregate keep
their order on one partition.

## Delivery guarantees

**At-least-once delivery with idempotent effects.** This is not exactly-once:
the outbox relay may publish an event more than once (e.g. a crash after publish
but before marking `published_at`), and a consumer may see the same event twice.
Correctness comes from the *effects* being idempotent:

- The relay only marks `published_at` after the broker acknowledges; on failure
  the event stays and is retried.
- Each consumer claims `(consumer, event_id)` in `processed_events` before acting,
  so a redelivered event is skipped.
- Business effects are independently idempotent (status-guarded transitions,
  `UNIQUE(event_id)` on notifications, version-guarded catalog projection).

Ordering is preserved **per aggregate** (same `partition_key` → same partition,
published in `outbox.id` order). There is no global ordering across aggregates.

## Envelope

```json
{
  "event_id": "uuid",
  "event_type": "OrderConfirmed",
  "event_version": 1,
  "occurred_at": "2026-12-21T11:26:10Z",
  "aggregate_id": "order:<uuid> or <store>:<product>",
  "aggregate_version": 42,
  "correlation_id": "uuid (optional)",
  "causation_id": "uuid (optional)",
  "payload": { }
}
```

Consumers MUST ignore unknown `event_type` values and SHOULD ignore
`event_version` values newer than they understand rather than crashing.

## Events

### Inventory (aggregate `store:product`, payload = `InventoryChanged`)

| Event | When |
|---|---|
| `InventoryReserved` | a reservation is created |
| `InventoryConfirmed` | a reservation is confirmed (sale) |
| `InventoryReleased` | a reservation is released (payment failed / cancel) |
| `InventoryExpired` | reservations past TTL are expired and stock restored |

```json
{
  "store_id": "store-1", "product_id": "product-1",
  "reservation_id": "uuid", "qty": 10,
  "available": 90, "reserved": 0, "confirmed": 10
}
```

Consumer: **catalog-projection** updates `available_cached`.

### Order (aggregate `order:<id>`, payload = `OrderChanged`)

| Event | When |
|---|---|
| `OrderCreated` | checkout created the order (PAYMENT_PENDING) |
| `OrderConfirmed` | payment succeeded and inventory confirmed |
| `OrderCancelled` | compensation: payment unavailable, or captured after TTL lapse |

```json
{
  "order_id": "uuid", "reservation_id": "uuid",
  "store_id": "store-1", "product_id": "product-1", "qty": 10,
  "user_id": "uuid", "status": "CONFIRMED", "amount_cents": 9990
}
```

Consumer: **notification-worker** (OrderConfirmed, OrderCancelled).

### Payment (aggregate `order:<id>`, payload = `PaymentChanged`)

| Event | When |
|---|---|
| `PaymentInitiated` | a charge was started |
| `PaymentSucceeded` | the provider webhook reported success |
| `PaymentFailed` | the provider webhook reported failure |

```json
{ "order_id": "uuid", "provider_ref": "pay_...", "status": "SUCCEEDED", "amount_cents": 9990 }
```

Consumer: **notification-worker** (PaymentFailed).

### NotificationRequested

Represents a user-facing notification to send. In this implementation the
notification-worker derives notifications directly from the lifecycle events
above and records each one in the `notifications` table (one row per source
`event_id`, making delivery idempotent). The `notifications` row is the
materialised `NotificationRequested`:

```json
{ "event_id": "uuid", "kind": "order_confirmed", "order_id": "uuid", "detail": "..." }
```

## Replay & dead letters

- **Replay:** `POST /internal/replay?from=<outbox_id>` re-publishes persisted
  events. A new consumer group reprocesses history to rebuild its state.
- **Dead letters:** an event a consumer fails after its retry budget is written
  to `dead_letter_events`. `GET /internal/dlq` lists them;
  `POST /internal/dlq/replay?consumer=<name>` clears the dedup claim and
  re-publishes them for reprocessing. Both endpoints require the service token.
