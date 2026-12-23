# Deploying Blinkut to Render

[`render.yaml`](render.yaml) is a **free, persistent** blueprint — no payment
info required. Render's free web service and free Key Value (Redis) do **not**
expire; Render's free *Postgres* expires after 30 days, so the blueprint does
**not** use it. Instead `DATABASE_URL` points at a free, non-expiring external
Postgres — **Neon** ([neon.tech](https://neon.tech), free, no card). The API
applies its migrations on boot and runs the reservation-expiry worker in-process.

### Set up the free Postgres (Neon)

1. Sign up at neon.tech (free; GitHub login works; no card).
2. Create a project → copy the **direct** connection string (the host *without*
   `-pooler`), which looks like
   `postgresql://user:pass@ep-xxx.region.aws.neon.tech/neondb?sslmode=require`.
   Use the direct string (not the pooled one) so `pgx` prepared statements work.

Eventing (outbox relay, catalog projection, notification worker) runs **live on
the free tier** over **Redis Streams** (`BROKER=redis`), using the same free
Render Key Value that backs rate limiting and caching — no Kafka cluster needed.
So the full event path works live: the outbox relay publishes committed events,
idempotent consumers project the catalog read model within seconds and fire
notifications, and events can be replayed. The relay and consumers run in-process
in the API (or as `cmd/worker`). To use Kafka/Redpanda instead, set `BROKER=kafka`
and `KAFKA_BROKERS` (see the optional paid section below). The core transactional
path — no-oversell reservations, checkout + signed webhook + idempotency,
saga/compensation, rate limiting, waiting room, backpressure, eval setup, metrics,
and the AI-ops copilot — runs regardless.

## Launch (free)

1. Code is on GitHub (private repo `bobby-nandigam/blinkut`).
2. Render dashboard → **New → Blueprint** → connect GitHub → pick the repo.
3. Set the two `sync: false` secrets it prompts for:
   - `DATABASE_URL` = your Neon **direct** connection string (from above)
   - `WEBHOOK_SECRET` = the deployment webhook secret from the assessment brief
4. **Apply.** Render creates the Key Value and the API web service and builds the
   Docker image. `JWT_SECRET` and `SERVICE_TOKEN` are auto-generated; migrations
   self-apply against Neon on boot.
5. The app uses `RENDER_EXTERNAL_URL` for the mock provider's webhook callback,
   so no manual `PAYMENT_BASE_URL` is needed.

### Already deployed with Render's managed Postgres? Switch to Neon

The first deploy used Render's managed (expiring) Postgres. To make it
persistent for free:

1. Create the Neon database (above).
2. Push the current `render.yaml` (managed Postgres removed) — already on `main`.
3. Render dashboard → **blinkut-api → Environment** → set `DATABASE_URL` to the
   Neon direct string → **Save** (triggers a redeploy; migrations re-run on Neon).
4. Re-run eval setup to seed data on Neon.
5. Delete the old `blinkut-db` Render Postgres (dashboard → the database →
   Settings → Delete) so it stops counting down — your data now lives in Neon.

Free web services spin down when idle and cold-start on the next request (a few
seconds); they stay reachable without your machine. Neon compute also suspends
when idle and resumes on connect (~sub-second). Nothing expires.

## Verify the live deployment

Replace `$URL` with the assigned URL (e.g. `https://blinkut-api.onrender.com`).

```bash
curl $URL/healthz      # {"status":"ok"}
curl $URL/readyz       # {"status":"ready"}
curl -XPOST $URL/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"product-1","stock":100,"users":1}'
```

Then the load test against the deployment, verifying oversell from the managed DB:

```bash
BASE_URL=$URL STOCK=2000 USERS=500 k6 run loadtest/flashsale.js
# verify oversell from Neon (use your Neon connection string):
PSQL="psql $NEON_DATABASE_URL" ./loadtest/verify_oversell.sh
```

## Optional — switch the event backbone to Kafka/Redpanda

Eventing already runs on free Redis Streams. To use Kafka/Redpanda instead (for
partitioned parallelism at higher scale), add a payment method to Render, extend
`render.yaml` with a Redpanda private service, and set `BROKER=kafka`:

```yaml
  - type: pserv
    name: blinkut-redpanda
    runtime: image
    plan: starter
    image: { url: docker.io/redpandadata/redpanda:latest }
    dockerCommand: >
      redpanda start --mode dev-container --smp 1 --overprovisioned
      --kafka-addr PLAINTEXT://0.0.0.0:9092
      --advertise-kafka-addr PLAINTEXT://blinkut-redpanda:9092
    disk: { name: redpanda-data, mountPath: /var/lib/redpanda/data, sizeGB: 1 }
```

and add to the API's env vars:

```yaml
      - key: BROKER
        value: kafka
      - key: KAFKA_BROKERS
        value: blinkut-redpanda:9092
```

Or point `KAFKA_BROKERS` at a managed Kafka (Redpanda Cloud / Upstash Kafka).
The web/API service should also move off `free` to avoid cold starts.

## Notes

- **Persistence & restarts:** Neon Postgres + Render free Key Value persist and
  do not expire; the API is stateless (the AI copilot's error buffer is
  per-instance in-memory by design). Everything survives restarts.
- **Observability:** Prometheus/Grafana are for local use
  (`docker compose --profile observability up`). On Render, point a hosted
  Prometheus (e.g. Grafana Cloud) at `$URL/metrics`.
- **Security:** `EVAL_ENABLED=true` here for assessment; set `false` for real
  production.
