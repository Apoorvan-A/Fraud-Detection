// k6 load test for the ingestion endpoint.
// Runs inside the grafana/k6 Docker container and hits the API running on the host.
//
// Usage:
//   docker run --rm -e BASE_URL=http://host.docker.internal:8000 \
//     -v "$PWD/loadtest:/scripts" grafana/k6 run /scripts/ingest_baseline.js
//
// This same script is reused before AND after the Redis Streams change so the
// before/after comparison is apples-to-apples (only the server architecture differs).

import http from "k6/http";
import { check } from "k6";
import { Counter } from "k6/metrics";

// host.docker.internal => the host machine from inside the container (Docker Desktop).
const BASE = __ENV.BASE_URL || "http://host.docker.internal:8000";

const accepted = new Counter("accepted_201");

export const options = {
  scenarios: {
    constant_load: {
      executor: "constant-vus",
      vus: __ENV.VUS ? parseInt(__ENV.VUS) : 50, // 50 concurrent virtual users
      duration: __ENV.DURATION || "30s",
    },
  },
  // Make the end-of-test summary report the percentiles we actually care about
  // (k6's default omits p99).
  summaryTrendStats: ["avg", "min", "med", "p(50)", "p(90)", "p(95)", "p(99)", "max"],
};

const CATEGORIES = ["grocery", "electronics", "travel", "dining", "fuel", "online"];

// Self-contained unique id (no external jslib import => works offline).
function uid() {
  return `${Date.now()}-${__VU}-${__ITER}-${Math.random().toString(36).slice(2)}`;
}

// setup() runs once; mint a JWT and share it with every VU.
export function setup() {
  const res = http.post(
    `${BASE}/token`,
    JSON.stringify({ client_id: "demo-client", client_secret: "demo-secret" }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(res, { "got token": (r) => r.status === 200 });
  return { token: res.json("access_token") };
}

export default function (data) {
  const payload = JSON.stringify({
    txn_id: uid(),
    user_id: `user-${Math.floor(Math.random() * 1000)}`, // spread across 1000 users
    amount: Math.round(Math.random() * 50000) / 100 + 1,
    currency: "USD",
    merchant: `merchant-${Math.floor(Math.random() * 200)}`,
    merchant_category: CATEGORIES[Math.floor(Math.random() * CATEGORIES.length)],
    lat: Math.random() * 180 - 90,
    lon: Math.random() * 360 - 180,
    event_ts: new Date().toISOString(),
  });

  const params = {
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${data.token}`,
      // Unique key per request => every request is a genuine new insert, so we are
      // measuring true write throughput, not the idempotent-replay fast path.
      "Idempotency-Key": uid(),
    },
  };

  const res = http.post(`${BASE}/transactions`, payload, params);
  // Accept BOTH 201 (synchronous create) and 202 (enqueued for async processing),
  // so this one script is reused across modes and the
  // before/after comparison stays apples-to-apples (only the architecture differs).
  check(res, { "accepted (201/202)": (r) => r.status === 201 || r.status === 202 });
  if (res.status === 201 || res.status === 202) accepted.add(1);
}
