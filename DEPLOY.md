# Deploying Blinkut to Render

The repo ships a [`render.yaml`](render.yaml) blueprint that provisions managed
Postgres, managed Key Value (Redis), a private Redpanda broker, and the API web
service. The API applies its migrations on boot and runs the expiry worker,
outbox relay, and event consumers in-process.

> Honesty note: this blueprint is ready to launch but has not been applied from
> the build environment, because deploying needs the repository owner's Render
> account. The steps below are exact; the live URL and a deployed load-test
> benchmark will be filled into the README once launched.

## One-time launch

1. Push this repo to GitHub.
2. In Render: **New → Blueprint**, pick the repo. Render reads `render.yaml`.
3. Set the one secret it asks for (marked `sync: false`):
   - `WEBHOOK_SECRET` = `whsec_set_me_from_the_assessment_brief`
4. **Apply**. Render creates the database, Key Value, Redpanda, and the API.
   `JWT_SECRET` and `SERVICE_TOKEN` are generated automatically.
5. `PAYMENT_BASE_URL` is not set, so the app uses Render's `RENDER_EXTERNAL_URL`
   (the public https URL) for the mock provider's webhook callback.

## Or with the CLI

```bash
render blueprint launch     # from the repo root, after `render login`
```

## Verify the live deployment

Replace `$URL` with the service URL Render assigns (e.g. `https://blinkut-api.onrender.com`).

```bash
curl $URL/healthz           # {"status":"ok"}
curl $URL/readyz            # {"status":"ready"} once DB is reachable

# eval setup is enabled (EVAL_ENABLED=true), returns tokens
curl -XPOST $URL/api/eval/setup -H 'Content-Type: application/json' \
  -d '{"store_id":"store-1","product_id":"product-1","stock":100,"users":1}'
```

Then run the load test against the deployment and verify oversell from the
managed DB:

```bash
BASE_URL=$URL STOCK=2000 USERS=500 k6 run loadtest/flashsale.js
PSQL="psql <render-external-db-url>" ./loadtest/verify_oversell.sh
```

## Notes & trade-offs

- **Persistence & restarts:** Postgres and Redpanda use managed storage / a
  disk, so the system survives restarts. The API is stateless (the error-sample
  buffer for the AI copilot is per-instance and in-memory by design).
- **Broker alternative:** if you prefer not to run Redpanda on Render, remove
  the `blinkut-redpanda` service and the `KAFKA_BROKERS` env var. The core path
  (reserve, checkout, payment, spike protection) runs unchanged; eventing
  (outbox relay, catalog projection, notifications) stays dormant until a broker
  is configured. Or point `KAFKA_BROKERS` at a managed Kafka (e.g. Redpanda
  Cloud / Upstash Kafka) connection string.
- **Observability:** Prometheus/Grafana are provided for local use via
  `docker compose --profile observability up`. On Render, point a hosted
  Prometheus (e.g. Grafana Cloud) at `$URL/metrics`, or scrape within the
  private network.
- **Security:** `EVAL_ENABLED` is true here for assessment. For a real
  production deployment set it to `false`.
