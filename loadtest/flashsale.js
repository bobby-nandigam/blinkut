// Blinkut flash-sale load test.
//
// Flow per iteration: reserve -> (on success) checkout with a unique
// Idempotency-Key -> immediately retry checkout with the SAME key (must not
// create a second order). Reserves that lose the race return 409 (sold out) or
// 429 (rate-limited / waiting room full); those are expected, not errors.
//
// The ONLY hard failure is overselling, which is checked against the database
// after the run (see loadtest/README.md and verify_oversell.sh) — not from here.
//
// Usage:
//   BASE_URL=http://localhost:8080 STOCK=2000 USERS=200 k6 run loadtest/flashsale.js
//
// The test seeds via POST /api/eval/setup, so EVAL_ENABLED must be true on the
// target. k6 setup() runs once and distributes the returned tokens across VUs.

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const STORE = __ENV.STORE || 'store-1';
const PRODUCT = __ENV.PRODUCT || 'product-1';
const STOCK = parseInt(__ENV.STOCK || '2000', 10);
const USERS = parseInt(__ENV.USERS || '200', 10);

const reserved = new Counter('biz_reserved');
const soldOut = new Counter('biz_sold_out_409');
const shed = new Counter('biz_shed_429');
const confirmedCheckout = new Counter('biz_checkout_ok');
const idemReplayOK = new Counter('biz_idem_replay_same_order');
const reserveLatency = new Trend('biz_reserve_latency', true);

const PEAK = parseInt(__ENV.PEAK || '3000', 10);
const RAMP = __ENV.RAMP || '15s';
const HOLD = __ENV.HOLD || '30s';

export const options = {
  scenarios: {
    spike: {
      executor: 'ramping-arrival-rate',
      startRate: Math.min(200, PEAK),
      timeUnit: '1s',
      preAllocatedVUs: parseInt(__ENV.PREALLOC || '300', 10),
      maxVUs: parseInt(__ENV.MAXVUS || '1500', 10),
      stages: [
        { target: Math.floor(PEAK / 2), duration: RAMP },
        { target: PEAK, duration: HOLD },
        { target: 0, duration: '10s' },
      ],
    },
  },
  // Report full latency percentiles. NOTE: http_req_failed counts 409 (sold
  // out) and 429 (shed) as "failed" because they are non-2xx; those are the
  // CORRECT flash-sale responses, so we do not set a pass/fail threshold on it.
  // The real pass/fail is OVERSOLD UNITS = 0, checked against the DB afterward.
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const res = http.post(`${BASE}/api/eval/setup`, JSON.stringify({
    store_id: STORE, product_id: PRODUCT, stock: STOCK, users: USERS,
  }), { headers: { 'Content-Type': 'application/json' } });
  check(res, { 'eval setup 200': (r) => r.status === 200 });
  const tokens = res.json('users').map((u) => u.token);
  return { tokens };
}

export default function (data) {
  const token = data.tokens[(__VU + __ITER) % data.tokens.length];
  const authJSON = { headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` } };

  const r = http.post(`${BASE}/api/cart/reserve`, JSON.stringify({
    store_id: STORE, product_id: PRODUCT, qty: 1,
  }), authJSON);
  reserveLatency.add(r.timings.duration);

  if (r.status === 409) { soldOut.add(1); return; }
  if (r.status === 429) { shed.add(1); return; }
  if (r.status !== 200) { return; }
  reserved.add(1);

  const reservationID = r.json('reservation_id');
  const idemKey = `${__VU}-${__ITER}-${Date.now()}`;
  const headers = { ...authJSON.headers, 'Idempotency-Key': idemKey };

  const c1 = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: reservationID }), { headers });
  if (c1.status === 429) { shed.add(1); return; }
  if (c1.status !== 201 && c1.status !== 200) { return; }
  confirmedCheckout.add(1);
  const orderID = c1.json('id');

  // Idempotency: same key must return the same order, never a new one.
  const c2 = http.post(`${BASE}/api/checkout`, JSON.stringify({ reservation_id: reservationID }), { headers });
  if ((c2.status === 200 || c2.status === 201) && c2.json('id') === orderID) {
    idemReplayOK.add(1);
  }
}
