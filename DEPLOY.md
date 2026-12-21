# Deploying Blinkut to Render

[`render.yaml`](render.yaml) is a **free-tier** blueprint: managed Postgres,
managed Key Value (Redis), and the API web service — no payment info required
(validated with `render blueprints validate` → `valid: true`). The API applies
its migrations on boot and runs the reservation-expiry worker in-process.

Eventing (outbox relay, catalog projection, notification worker) needs a Kafka
broker. Render private services have no free tier, so the free blueprint omits
the broker and leaves `KAFKA_BROKERS` unset. The system degrades to the core
transactional path **by design**: events still commit to the `outbox` table in
the same transaction as business state; they simply are not published until a
broker is configured. Everything else runs live — no-oversell reservations,
checkout + signed webhook + idempotency, saga/compensation, rate limiting,
waiting room, backpressure, eval setup, metrics, and the AI-ops copilot.

## Launch (free)

1. Code is on GitHub (private repo `bobby-nandigam/blinkut`).
2. Render dashboard → **New → Blueprint** → connect GitHub → pick the repo.
   Render reads `render.yaml`.
3. Set the one secret it prompts for (`sync: false`):
   - `WEBHOOK_SECRET` = `whsec_set_me_from_the_assessment_brief`
4. **Apply.** Render creates the database, Key Value, and the API web service and
   builds the Docker image. `JWT_SECRET` and `SERVICE_TOKEN` are auto-generated.
5. The app uses `RENDER_EXTERNAL_URL` for the mock provider's webhook callback,
   so no manual `PAYMENT_BASE_URL` is needed.

Free web services spin down when idle and cold-start on the next request (a few
seconds); they stay reachable without your machine.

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
PSQL="render psql blinkut-db --confirm" ./loadtest/verify_oversell.sh   # or psql with the external DB URL
```

## Full stack (paid, optional) — enable eventing in production

Add a payment method to Render, then extend `render.yaml` with a Redpanda
private service and point the API at it:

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
      - key: KAFKA_BROKERS
        value: blinkut-redpanda:9092
```

Or point `KAFKA_BROKERS` at a managed Kafka (Redpanda Cloud / Upstash Kafka).
The web/API service should also move off `free` to avoid cold starts.

## Notes

- **Persistence & restarts:** managed Postgres + Key Value persist; the API is
  stateless (the AI copilot's error buffer is per-instance in-memory by design).
- **Observability:** Prometheus/Grafana are for local use
  (`docker compose --profile observability up`). On Render, point a hosted
  Prometheus (e.g. Grafana Cloud) at `$URL/metrics`.
- **Security:** `EVAL_ENABLED=true` here for assessment; set `false` for real
  production.
