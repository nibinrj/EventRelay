import http from "k6/http";
import { check } from "k6";
import { Counter, Rate, Trend } from "k6/metrics";

const BASE_URL = (__ENV.BASE_URL || "http://localhost:8080").replace(/\/+$/, "");
const JWT_TOKEN = __ENV.JWT_TOKEN || "";
const RATE = parseInt(__ENV.RATE || "200", 10);
const DURATION = __ENV.DURATION || "30s";
const PRE_ALLOCATED_VUS = parseInt(__ENV.VUS || "50", 10);
const MAX_VUS = Math.max(PRE_ALLOCATED_VUS * 2, 100);
const USE_IDEMPOTENCY_KEY = (__ENV.USE_IDEMPOTENCY_KEY || "true").toLowerCase() === "true";
const EVENT_TYPE = __ENV.EVENT_TYPE || "order.created";

if (!JWT_TOKEN) {
  throw new Error("JWT_TOKEN env var is required (mint one via cmd/cli or API helper)");
}

const ingestAccepted = new Counter("eventrelay_ingest_accepted");
const ingestRateLimited = new Counter("eventrelay_ingest_rate_limited");
const ingestErrors = new Counter("eventrelay_ingest_errors");
const ingestSuccessRate = new Rate("eventrelay_ingest_success_rate");
const ingestLatencyMs = new Trend("eventrelay_ingest_latency_ms", true);

export const options = {
  summaryTrendStats: ["avg", "min", "med", "max", "p(90)", "p(95)", "p(99)"],
  scenarios: {
    constant_ingest: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<500"],
    eventrelay_ingest_success_rate: ["rate>0.95"],
  },
};

function makeIdempotencyKey() {
  return `k6-${__VU}-${__ITER}-${Date.now()}-${Math.floor(Math.random() * 1e9)}`;
}

export default function () {
  const uniqueId = makeIdempotencyKey();
  const payload = JSON.stringify({
    event_type: EVENT_TYPE,
    payload: {
      order_id: uniqueId,
      amount_cents: 1000 + (__ITER % 5000),
      currency: "USD",
      vu: __VU,
      iter: __ITER,
      sent_at: new Date().toISOString(),
    },
  });

  const headers = {
    "Content-Type": "application/json",
    Authorization: `Bearer ${JWT_TOKEN}`,
  };
  if (USE_IDEMPOTENCY_KEY) {
    headers["Idempotency-Key"] = uniqueId;
  }

  const res = http.post(`${BASE_URL}/events`, payload, {
    headers,
    timeout: "10s",
    tags: { endpoint: "post_events" },
  });

  ingestLatencyMs.add(res.timings.duration);

  if (res.status === 200 || res.status === 202) {
    ingestAccepted.add(1);
    ingestSuccessRate.add(true);
  } else if (res.status === 429) {
    ingestRateLimited.add(1);
    ingestSuccessRate.add(false);
  } else {
    ingestErrors.add(1);
    ingestSuccessRate.add(false);
  }

  check(res, {
    "status is 202/200 or 429": (r) => r.status === 202 || r.status === 200 || r.status === 429,
  });
}

export function handleSummary(data) {
  const totalReqs = data.metrics.http_reqs ? data.metrics.http_reqs.values.count : 0;
  const reqRate = data.metrics.http_reqs ? data.metrics.http_reqs.values.rate : 0;
  const p50 = (data.metrics.eventrelay_ingest_latency_ms && data.metrics.eventrelay_ingest_latency_ms.values.med) || 0;
  const p95 = (data.metrics.eventrelay_ingest_latency_ms && data.metrics.eventrelay_ingest_latency_ms.values["p(95)"]) || 0;
  const p99 = (data.metrics.eventrelay_ingest_latency_ms && data.metrics.eventrelay_ingest_latency_ms.values["p(99)"]) || 0;
  const accepted = data.metrics.eventrelay_ingest_accepted ? data.metrics.eventrelay_ingest_accepted.values.count : 0;
  const rl = data.metrics.eventrelay_ingest_rate_limited ? data.metrics.eventrelay_ingest_rate_limited.values.count : 0;
  const errs = data.metrics.eventrelay_ingest_errors ? data.metrics.eventrelay_ingest_errors.values.count : 0;

  const summary = {
    base_url: BASE_URL,
    configured_rate_rps: RATE,
    duration: DURATION,
    total_requests: totalReqs,
    achieved_rps: Number(reqRate.toFixed(2)),
    accepted,
    rate_limited_429: rl,
    errors: errs,
    latency_ms: {
      p50: Number(p50.toFixed(2)),
      p95: Number(p95.toFixed(2)),
      p99: Number(p99.toFixed(2)),
    },
  };

  return {
    stdout: `\n=== EventRelay k6 Summary ===\n${JSON.stringify(summary, null, 2)}\n`,
  };
}
