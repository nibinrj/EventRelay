# EventRelay — Verification & Benchmark Results

**Date:** 2026-12-20
**Platform:** Windows (Docker Desktop 29.6.1, Compose v5.2.0, 16 vCPUs, 7,788 MiB Docker VM RAM)
**Toolchain:** Go 1.27.1 (`windows/amd64`), `golang:1.27-alpine` (Linux `-race`), k6 v2.2.0, Terraform v1.15.7
**Stack:** PostgreSQL 16-alpine (Flyway 10.22.0 V1+V2), Redis 7-alpine, Apache Kafka 3.9.0 (KRaft, 6 partitions), OTel Collector 0.111.0, Jaeger 1.60, Prometheus v2.55.0, Grafana 11.3.0, 1× `api`, 1× `publisher`, 2× `worker` (`worker-1`, `worker-2`), 1× `mockreceiver`

---

## 1. Before / After `k6` Load Test Benchmark

Both runs sent the identical `loadtest/k6_events.js` profile against `POST /events` with unique `Idempotency-Key` headers:
- **Rate / Duration / VUs:** `RATE=100` req/s, `DURATION=20s`, `VUS=30` (`2,001` events total per run)
- **Event pattern:** `order.created` → 1 subscriber (`max_in_flight: 32`, `timeout_ms: 5000`) pointing at `http://mockreceiver:8090/webhook`
- **Receiver fault injection:** `status_code=200`, `delay_ms=50`, `fail_rate=0.0` (simulates a steady 50 ms downstream webhook)
- **Baseline worker env:** `WORKER_CONCURRENCY=4`, `SUBSCRIBER_CACHE_ENABLED=false`, `SUBSCRIBER_INFLIGHT_CAP=4`
- **Tuned worker env:** `WORKER_CONCURRENCY=32`, `SUBSCRIBER_CACHE_ENABLED=true`, `SUBSCRIBER_INFLIGHT_CAP=32`

| Metric | Baseline (`conc=4`, `cache=false`, `cap=4`) | Tuned (`conc=32`, `cache=true`, `cap=32`) | Improvement |
|---|---:|---:|---:|
| Events ingested (`202 Accepted`) | 2,001 / 2,001 (100.00%) | 2,001 / 2,001 (100.00%) | — |
| HTTP errors / `429` | 0 / 0 | 0 / 0 | — |
| Achieved ingest rate | 99.91 req/s | 100.02 req/s | — |
| Ingest latency `p50` | 16.00 ms | 6.14 ms | **2.61× faster** (−61.6%) |
| Ingest latency `p95` | 35.22 ms | 22.21 ms | **1.59× faster** (−36.9%) |
| Ingest latency `p99` | n/a *(see caveats)* | 98.25 ms | — |
| Total wall time (ingest + full drain) | 43.75 s | 22.43 s | **1.95× faster** (−48.7%) |
| Receiver elapsed window | 42,960 ms | 21,296 ms | **2.02× shorter** (−50.4%) |
| Receiver delivery throughput | 46.58 del/s | 93.96 del/s | **2.02× higher** (+101.7%) |
| Outbound HTTP attempt `p50` / `p95` / `p99` | 51.00 / 51.00 / 52.00 ms | 51.00 / 52.00 / 53.00 ms | steady (50 ms injected) |
| Outbound HTTP attempt `avg` | 50.67 ms | 50.89 ms | steady (50 ms injected) |
| **End-to-end latency `p50`** (`delivered_at - created_at`) | 11,914.05 ms | 1,076.11 ms | **11.07× faster** (−91.0%) |
| **End-to-end latency `p95`** (`delivered_at - created_at`) | 23,157.40 ms | 3,095.00 ms | **7.48× faster** (−86.6%) |
| **End-to-end latency `p99`** (`delivered_at - created_at`) | 26,121.33 ms | 3,183.13 ms | **8.21× faster** (−87.8%) |
| Subscriber cache hit rate | 0.0% (`bypass=2,001`) | **99.95%** (`hit=2,000`, `miss=1`) | 2,000× fewer DB reads |
| Unique events delivered | 2,001 | 2,001 | 100% delivered |
| Duplicate deliveries | 0 | 0 | 0 duplicates |
| Failed responses / signature errors | 0 / 0 | 0 / 0 | 0 failures |

*Why the gap is so large:* With `delay_ms=50`, a global per-subscriber Redis in-flight cap of `4` theoretically tops out around `4 / 0.050s = 80 del/s` (46.58 del/s realized with polling/claim/DB overhead), falling behind the 100 RPS ingest rate and building a backlog of ~26 s. Raising `WORKER_CONCURRENCY` and `SUBSCRIBER_INFLIGHT_CAP` to `32` removes that queue buildup, while enabling the encrypted Redis subscriber cache drops fan-out lookups from 2,001 Postgres reads to 1 cache miss + 2,000 hits.

---

## 2. Worker-Kill Chaos Test (`loadtest/chaos_kill_worker.ps1`)

- **Run ID:** `chaos-ae9259ce`
- **Configuration:** 2 workers (`worker-1`, `worker-2`) running at `WORKER_CONCURRENCY=32`, `SUBSCRIBER_CACHE_ENABLED=true`, `SUBSCRIBER_INFLIGHT_CAP=32`, `LEASE_TTL=30s`, `delay_ms=50`
- **Event type:** `chaos.order.created` (isolated from `bench-receiver`'s `order.*` pattern)
- **Fault:** `docker kill eventrelay-worker-1` (`SIGKILL`) executed at event `#50` of `200`

| Metric | Value |
|---|---:|
| `expected_events` | 200 |
| `delivered_rows` | 200 |
| `dead_rows` | 0 |
| `lost_events` | **0** |
| `db_duplicate_deliveries` | **0** |
| `db_total_attempts` | 200 |
| `db_extra_attempts` | 0 |
| `receiver_total_received` | 200 |
| `receiver_unique_events` | 200 |
| `receiver_duplicate_deliveries` | **0** |
| `failed_responses` | 0 |
| `elapsed_ms` (first → last received) | 53,583 ms |

**Observed recovery timeline:**
1. `worker-1` was `SIGKILL`ed mid-run at event `#50`; `worker-2` immediately processed up to `delivered=126`, with `in_flight=2` rows still leased by dead `worker-1`.
2. After `worker-1`'s `30s` PostgreSQL lease expired, `worker-2` reclaimed and completed both orphaned deliveries (`delivered=128`, `in_flight=0`).
3. After Kafka consumer group session timeout expired and partitions rebalanced from `worker-1` to `worker-2`, the remaining `72` events were materialized and delivered (`delivered=200`, `pending=0`, `in_flight=0`, `dead=0`).
4. `worker-1` was restarted and the temporary chaos subscriber was deactivated via `PUT /subscribers/{id}` `{"active":false}`.

*(Note: EventRelay provides at-least-once delivery semantics; `0` duplicates occurred in this run because `worker-1` had not completed the HTTP POST before `SIGKILL` on its 2 in-flight rows.)*

---

## 3. Automated Test & Validation Summary

| Check | Result |
|---|---|
| `go build ./...` | PASS |
| `go vet ./...` | PASS |
| `gofmt -l .` | PASS (empty after formatting fixes) |
| `go test -count=1 ./internal/...` | PASS (7/7 test packages) |
| Linux `-race` (`golang:1.27-alpine`, `CGO_ENABLED=1 go test -race -count=1 ./internal/...`) | PASS (7/7 packages, 0 races) |
| `go test -tags=integration -v -count=1 -timeout=10m ./tests/integration/...` | PASS 6/6 (`107.046s`, real Postgres 16 + V1/V2, Redis 7, Kafka 3.9 KRaft) |
| `docker compose config --quiet` | PASS |
| `docker compose up -d --wait` (after Kafka mount fix) | PASS (all 14 services healthy/exited 0 in 30s) |
| `terraform fmt -check -recursive` / `init -backend=false` / `validate` | PASS (`Success! The configuration is valid.`) |
| `cmd/cli` (`token mint`, `stats`, `sub list`, `dlq list`) | PASS |
| `GET /dashboard` | PASS (`HTTP 200`, 32,550 bytes) |
| Prometheus targets (`:9090/api/v1/targets`) | PASS (6/6 targets `up`, clean `component=` labels) |
| Prometheus `eventrelay_dlq_count` & `eventrelay_http_requests_total` | PASS (exposed and scraped) |
| Jaeger traced services (`:16686/api/services`) | PASS (`eventrelay-api`, `eventrelay-worker`, `eventrelay-publisher`) |
| Grafana health (`:3000/api/health`) | PASS (`{"database":"ok","version":"11.3.0"}`) |

### `testcontainers-go` Integration Breakdown
- `TestIntegration/SchemaAndTransactionalOutbox` — PASS (`0.23s`)
- `TestIntegration/IdempotencyReplayAndConflict` — PASS (`0.06s`)
- `TestIntegration/SecretEncryptionAtRestAndRotation` — PASS (`4.00s`)
- `TestIntegration/RedisLuaRateLimiterAndInFlightSemaphore` — PASS (`0.56s`)
- `TestIntegration/KafkaPartitioningAndRedeliveryDedup` — PASS (`3.05s`)
- `TestIntegration/EndToEndFlowRetryDLQAndReplay` — PASS (`8.84s`)

---

## 4. Issues Caught & Fixed During Verification

1. **P0 — Kafka consumer skipped uncommitted records on handler error** (`internal/kafka/kafka.go`): updated to retry failing records in-place with backoff so `franz-go` cannot commit past a failed offset.
2. **P0 — Kafka Compose volume permission crash loop** (`docker-compose.yml`, `deploy/kind/manifests/05-kafka.yaml`): moved `KAFKA_LOG_DIRS` and volume mount from `/tmp/kraft-combined-logs` (created `root:root`) to `/var/lib/kafka/data` (pre-created `appuser:root` in `apache/kafka:3.9.0`).
3. **P1 — `http.Client.Timeout` truncated per-subscriber `timeout_ms > 5s`** (`internal/webhook/webhook.go`): switched strictly to per-request `context.WithTimeout`.
4. **P1 — `eventrelay_dlq_count` gauge never updated** (`internal/publisher/publisher.go`): polled `CountUnreplayedDLQ` alongside `CountOutboxLag` every 5s.
5. **P1 — Missing lease-owner fencing on DB state transitions** (`internal/db/repository.go`, `internal/publisher/publisher.go`, `internal/worker/worker.go`): added `status` + owner checks returning `ErrNotFound` on stale workers.
6. **P2 — `chaos_kill_worker.ps1` cleanup left orphaned active subscribers** (`loadtest/chaos_kill_worker.ps1`): switched cleanup to `PUT {"active":false}`.
7. **P2 — `k6_events.js` `handleSummary` crashed on missing `p(99)`** (`loadtest/k6_events.js`): added `summaryTrendStats` including `p(99)` and null-safe guards (fixed between Baseline and Tuned runs).
8. **P2 — Double-replay guard on `ReplayDeadLetter`, malformed Kafka JSON logging, dashboard WS refresh throttling, `rotate-secret` `grace_seconds: 0`, unmatched route Prometheus cardinality, `service:` label collision in `prometheus.yml`, `gofmt`, and `.dockerignore` (cut build context from ~730 MB to <1 MB).**

---

## 5. Measurement Caveats

- **Host port `8090` conflict:** On this test machine an unrelated host `java` process (PID 8908) was bound to port `8090`. Benchmarks and the chaos test used a temporary Compose override mapping `mockreceiver` host port to `18090:8090` while keeping internal Docker DNS at `http://mockreceiver:8090/webhook` and leaving `docker-compose.yml` unmodified.
- **Baseline `p(99)` missing:** The Baseline run hit the `k6_events.js` `p(99)` bug in `handleSummary` (fixed immediately before the Tuned run); all other Baseline metrics printed cleanly via k6's built-in summary.
- **Tuned E2E SQL row count (`2,003` vs `2,001`):** The timestamp window `delivered_at > $BeforeMaxTime` included 2 trailing Baseline rows finishing at the same millisecond boundary as `MAX(attempted_at)`. Outbound `delivery_attempts` and `mockreceiver /stats` both counted exactly `2,001` rows.
- **Single-host loopback:** All services shared one Docker Desktop VM (16 vCPUs, 7.6 GiB RAM), so numbers reflect local containerized performance rather than cross-AZ network RTT or managed RDS/MSK latency.
