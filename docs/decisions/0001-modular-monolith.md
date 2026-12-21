# 0001 — Modular monolith over microservices

## Status
Accepted (P0).

## Context
The spec asks for five independently understandable services and forbids one
service writing another's database. A full microservice deployment (five
processes, inter-service RPC, separate datastores) is a large amount of
operational surface for a single-author, deadline-bound assessment, and the
network hops add failure modes that distract from the core requirement:
zero oversell under concurrency.

## Decision
Build a modular monolith. Each bounded context (catalog, inventory, checkout,
payment) is its own Go package that owns its tables and exposes a service
interface. Cross-context calls go through those interfaces (e.g. checkout
depends on `InventoryPort`, not on inventory's SQL). The whole thing runs in one
`api` process; the expiry worker also ships as a standalone binary.

## Consequences
- Context boundaries are enforced in code review and by the package layout, not
  by the network. The "no service writes another's tables" rule holds: only
  `internal/inventory` writes `inventory`/`reservations`.
- One transaction can still span a single context cleanly; cross-context
  coordination (the saga) uses separate transactions with idempotent effects,
  exactly as it would across services — so extracting a context later is a
  mechanical change, not a redesign.
- Simpler local run and deployment (one image), fewer places for secrets and
  config to drift.
- Trade-off: contexts share a process and a connection pool, so a pathological
  load in one can affect others. Acceptable at this scale; the interfaces are the
  seam along which to split if that becomes real.
