# EventRelay

Multi-tenant webhook event delivery platform in Go. Applications send events (for example, `order.paid` or `build.failed`), and EventRelay delivers each event reliably to matching subscriber webhook URLs with transactional durability, Kafka decoupling, Redis atomic rate limiting and in-flight caps, exponential backoff retries, a dead-letter queue (DLQ) with CLI replay, encrypted secret rotation, and live WebSocket status streaming.

## How It Works

```mermaid
flowchart LR
    Client["Client (JWT + Idempotency-Key)"] -->|POST /events| API["api (Gateway + Ingest)"]
    API -->|Lua token bucket| Redis[(Redis 7)]
    API -->|Single tx: events + outbox| PG[(PostgreSQL 16)]
    Pub["publisher"] -->|FOR UPDATE SKIP LOCKED| PG
    Pub -->|"Produce (key=event_id)"| Kafka["Apache Kafka (KRaft)"]
    Worker["worker pool"] -->|Consume & materialize| Kafka
    Worker -->|Cached encrypted subs / in-flight cap| Redis
    Worker -->|Claim due / expired leases| PG
    Worker -->|"POST + HMAC-SHA256 + traceparent"| Sub["Subscriber Webhook"]
    Worker -->|Status events Pub/Sub| Redis
    Redis -->|Fan-out by tenant_id| API
    API -->|GET /ws| Dash["Live Dashboard (/dashboard)"]
```

1. **Gateway & Ingest (`cmd/api`):** Validates the HS256 JWT (`tenant_id`, `api_key_id`), enforces a per-`api_key_id` rate limit using an atomic Redis Lua token bucket, validates the payload, and inserts `events` + `outbox` in one PostgreSQL transaction.
2. **Idempotency-Key:** `events` stores the SHA-256 `request_hash` of the canonical `{event_type, payload}` along with `response_status` and `response_body`. Retrying with the same key and payload returns the original stored response (`Idempotent-Replayed: true`); reusing the same key with a different payload returns `409 Conflict`.
3. **Outbox Publisher (`cmd/publisher`):** Claims pending (and stale `processing`) outbox rows with `FOR UPDATE SKIP LOCKED` and publishes to Kafka topic `eventrelay.events`, always partitioned by **`event_id`** so a busy tenant spreads across partitions.
4. **Delivery Workers (`cmd/worker`):** Consume Kafka records with manual offset commits (retrying failed records in-place with backoff so offsets are never skipped), materialize `(event_id, subscriber_id)` delivery rows with `ON CONFLICT DO NOTHING`, and poll due or lease-expired rows with `FOR UPDATE SKIP LOCKED`. Each worker enforces a per-subscriber Redis Lua sorted-set in-flight semaphore (with expiring leases), decrypts secrets in memory, and sends `POST` requests with `X-EventRelay-Event-Id`, `X-EventRelay-Delivery-Id`, `X-EventRelay-Attempt`, `X-EventRelay-Timestamp`, `X-EventRelay-Signature`, and W3C `traceparent`.
5. **Retries & DLQ:** `408`, `429`, `5xx`, and network errors retry with exponential backoff + full jitter (defaults: `max_attempts=5`, `base_backoff=1s`, `max_backoff=60s`, `timeout=5s`, `lease_ttl=30s`). Other `4xx` responses go straight to `dead_letters`. Exhausted deliveries move to `dead_letters` and can be inspected and replayed via HTTP or `cmd/cli`.
6. **Secret Encryption & Rotation:** Plaintext webhook secrets are never stored in PostgreSQL or Redis. Secrets are encrypted with **AES-256-GCM** using `ENCRYPTION_KEY`. `POST /subscribers/{id}/rotate-secret` shifts the current secret to `previous_secret_encrypted` for a configurable grace window (default `24h`), during which workers send dual `v1=` HMAC signatures (`X-EventRelay-Signature: v1=<current>,v1=<previous>`).
7. **Live Status & Observability:** Workers publish status updates to Redis Pub/Sub; `api` fans them out over `GET /ws` (tenant-scoped JWT) to the embedded dashboard at `GET /dashboard`. Every event carries a single OpenTelemetry trace across API → Kafka → Worker → Webhook, alongside Prometheus metrics and a provisioned Grafana dashboard.

> **Delivery semantics:** EventRelay provides **at-least-once delivery with deduplication**. `UNIQUE (event_id, subscriber_id)` deduplicates Kafka redeliveries so duplicate delivery rows are not created. Across the external HTTP boundary, a `SIGKILL` occurring after a subscriber returns `200` and before PostgreSQL commits `delivered` can trigger a lease-expiry retry carrying the same `X-EventRelay-Event-Id` so receivers can deduplicate.

## Tech Stack

| Layer | Technology |
| --- | --- |
| Language & HTTP | Go 1.26 (`go.mod`, tested on Go 1.27.1), `net/http`, goroutines, channels, `context` |
| Database & Migrations | PostgreSQL 16 (`jackc/pgx/v5`), Flyway 10 (`migrations/V1__*.sql`, `V2__*.sql`) |
| Cache, Rate Limit, Semaphores, Pub/Sub | Redis 7 (`redis/go-redis/v9`) + Lua scripts |
| Messaging | Apache Kafka 3.9 KRaft (`twmb/franz-go`, pure Go) |
| Auth, Crypto & WebSockets | `golang-jwt/jwt/v5` (HS256), AES-256-GCM, `coder/websocket` |
| Observability | OpenTelemetry (OTLP gRPC → OTel Collector → Jaeger), Prometheus, Grafana 11 |
| Testing & Load | `testcontainers-go`, `go test -race`, `k6`, PowerShell worker-kill chaos script |
| Local & Cloud Infra | Docker Compose, `kind` manifests, Terraform (AWS ECS/Fargate, RDS, ElastiCache, VPC, IAM, ECR, ALB), GitHub Actions |

## Quick Start (Docker Compose)

Start the full local stack (PostgreSQL, Flyway, Redis, Kafka KRaft, OTel Collector, Jaeger, Prometheus, Grafana, `api`, `publisher`, `worker-1`, `worker-2`, `mockreceiver`):

```powershell
docker compose up -d --build
```

| Service | URL |
| --- | --- |
| API Gateway | `http://localhost:8080` |
| Live Dashboard | `http://localhost:8080/dashboard` |
| Grafana | `http://localhost:3000` (anonymous viewer enabled, admin/admin) |
| Jaeger Traces | `http://localhost:16686` |
| Prometheus | `http://localhost:9090` |
| Mock Receiver | `http://localhost:8090` |
| Publisher / Worker Metrics | `:9101` / `:9102` / `:9103` |

### End-to-End Walkthrough

1. Mint a dev JWT (uses the default dev secret from `docker-compose.yml`):

```powershell
$TOKEN = go run ./cmd/cli token mint `
  --secret dev-eventrelay-jwt-secret-change-in-production `
  --tenant acme `
  --key acme-key-1
```

2. Register a subscriber pointing at `mockreceiver` (the plaintext `secret` is returned once):

```powershell
go run ./cmd/cli sub create `
  --token $TOKEN `
  --name orders-hook `
  --url http://mockreceiver:8090/webhook `
  --patterns "order.*" `
  --max-in-flight 16
```

3. Send an event with an `Idempotency-Key`:

```powershell
curl.exe -X POST http://localhost:8080/events `
  -H "Authorization: Bearer $TOKEN" `
  -H "Content-Type: application/json" `
  -H "Idempotency-Key: ord-1001-paid" `
  -d '{"event_type":"order.paid","payload":{"order_id":"1001","amount_cents":4999}}'
```

4. Open `http://localhost:8080/dashboard`, paste `$TOKEN`, and watch live delivery status over WebSocket, or inspect stats and `mockreceiver`:

```powershell
go run ./cmd/cli stats --token $TOKEN
curl.exe http://localhost:8090/stats
```

5. Rotate a subscriber secret or manage dead letters:

```powershell
go run ./cmd/cli sub rotate-secret <subscriber-id> --grace-seconds 86400 --token $TOKEN
go run ./cmd/cli dlq list --token $TOKEN
go run ./cmd/cli dlq inspect <dlq-id> --token $TOKEN
go run ./cmd/cli dlq replay <dlq-id> --token $TOKEN
go run ./cmd/cli dlq replay --all --token $TOKEN
```

6. Tear down:

```powershell
docker compose down -v
```

## HTTP API

| Method | Path | Auth | Description |
| --- | --- | --- | --- |
| `GET` | `/healthz` | Public | Postgres + Redis health check |
| `GET` | `/metrics` | Public | Prometheus metrics |
| `GET` | `/dashboard` | Public | Embedded live WebSocket dashboard |
| `GET` | `/ws` | JWT (`Authorization` or `?token=`) | Tenant-scoped live delivery status stream |
| `POST` | `/events` | JWT + rate limit | Ingest event (optional `Idempotency-Key`; replay returns stored response, mismatch returns `409`) |
| `GET` | `/events`, `/events/{id}` | JWT + rate limit | List or fetch events |
| `GET` | `/deliveries`, `/deliveries/{id}/attempts` | JWT + rate limit | List deliveries (filter by `status`, `event_id`, `subscriber_id`) and attempt history |
| `GET` | `/stats` | JWT + rate limit | Aggregate event, delivery, and DLQ counts |
| `POST/GET/PUT/DELETE` | `/subscribers`, `/subscribers/{id}` | JWT + rate limit | Subscriber CRUD (secrets encrypted at rest, never returned on read) |
| `POST` | `/subscribers/{id}/rotate-secret` | JWT + rate limit | Rotate secret with grace window (`grace_seconds > 0`) |
| `GET` | `/dlq`, `/dlq/{id}` | JWT + rate limit | List/inspect dead letters (`?include_replayed=true`) |
| `POST` | `/dlq/{id}/replay`, `/dlq/replay-all` | JWT + rate limit | Replay dead-letter deliveries |

## Benchmarks & Chaos Test Results

Measured on Docker Desktop (16 vCPUs, 7.6 GiB RAM) with `loadtest/k6_events.js` (`RATE=100`, `DURATION=20s`, `VUS=30`, `2,001` events/run) and `mockreceiver` injecting `50 ms` webhook latency. Full methodology and caveats are in [loadtest/BENCHMARKS.md](loadtest/BENCHMARKS.md).

| Metric | Baseline (`conc=4`, `cache=false`, `cap=4`) | Tuned (`conc=32`, `cache=true`, `cap=32`) | Improvement |
| --- | ---: | ---: | ---: |
| Ingest accepted / RPS | 2,001 (100%) / 99.91 req/s | 2,001 (100%) / 100.02 req/s | — |
| Wall time (ingest + drain) | 43.75 s | 22.43 s | **1.95× faster** |
| Receiver throughput | 46.58 del/s | 93.96 del/s | **2.02× higher** |
| End-to-end latency `p50` | 11,914 ms | 1,076 ms | **11.07× faster** |
| End-to-end latency `p95` | 23,157 ms | 3,095 ms | **7.48× faster** |
| End-to-end latency `p99` | 26,121 ms | 3,183 ms | **8.21× faster** |
| Subscriber cache hit rate | 0.0% (`bypass=2,001`) | **99.95%** (`hit=2,000`, `miss=1`) | 2,000× fewer DB reads |
| Unique / duplicates / failed | 2,001 / 0 / 0 | 2,001 / 0 / 0 | — |

**Worker-kill chaos test** (`loadtest/chaos_kill_worker.ps1`, `docker kill eventrelay-worker-1` at event `#50` of `200`):
- `expected_events=200`, `delivered_rows=200`, `dead_rows=0`, `lost_events=0`
- `db_duplicate_deliveries=0`, `receiver_unique_events=200`, `receiver_duplicate_deliveries=0`
- `2` orphaned `in_flight` rows were reclaimed by `worker-2` after the `30s` lease expired, and Kafka rebalance completed the remaining `72` events (`elapsed_ms=53,583`).

## Testing, Kubernetes & Terraform

```powershell
# Unit tests (run with -race on Linux/CI; Windows requires gcc/cgo for -race)
go test -race -v ./internal/... ./cmd/...

# Integration tests (real Postgres 16 + Flyway SQL, Redis 7, Kafka 3.9 KRaft)
go test -race -tags=integration -v -count=1 -timeout=10m ./tests/...

# Terraform validation (no AWS apply)
terraform -chdir=deploy/terraform fmt -check -recursive
terraform -chdir=deploy/terraform init -backend=false
terraform -chdir=deploy/terraform validate

# k6 load test & worker-kill chaos test
k6 run -e BASE_URL=http://localhost:8080 -e JWT_TOKEN=$TOKEN -e RATE=100 -e DURATION=20s -e VUS=30 loadtest/k6_events.js
pwsh -NoProfile -ExecutionPolicy Bypass -File loadtest/chaos_kill_worker.ps1
```

See [Makefile](Makefile) for `kind-up`, `kind-load`, `kind-apply`, `build`, `up`, `down`, and [.github/workflows/ci.yml](.github/workflows/ci.yml) for the CI pipeline (`lint-vet`, `test` with `-race` + `testcontainers-go`, 5-target `docker-build`, `terraform`, and `k8s-validate`).

## Project Layout

```text
cmd/
  api/            # Gateway, REST API, /ws, embedded /dashboard
  publisher/      # Transactional outbox poller -> Kafka (key=event_id)
  worker/         # Kafka consumer + delivery goroutine pool + retries/DLQ
  cli/            # Token mint, subscriber CRUD/rotate, DLQ inspect/replay
  mockreceiver/   # Load/chaos webhook receiver with fault injection
internal/
  api/ auth/ config/ crypto/ db/ kafka/ publisher/ redisx/ telemetry/ webhook/ worker/ ws/
migrations/       # Flyway V1 & V2 PostgreSQL schema and indexes
tests/integration/# testcontainers-go end-to-end suite
deploy/
  observability/  # OTel Collector, Prometheus, Grafana dashboard & provisioning
  kind/           # kind cluster config and Kubernetes manifests
  terraform/      # AWS ECS/Fargate, RDS, ElastiCache, VPC, IAM, ECR, ALB
loadtest/         # k6 script, chaos_kill_worker.ps1, BENCHMARKS.md
```
