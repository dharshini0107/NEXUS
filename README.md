# NEXUS — Durable Job Orchestration Platform

**A Go-based job orchestration system designed for reliable asynchronous execution, concurrency control, and worker recovery.**

NEXUS manages background jobs through persistent storage, concurrent workers, lease-based execution, retries, scheduling, and idempotent job creation.

It is built to address a core backend engineering problem: **how do you process background work reliably when workers crash, requests are repeated, or multiple workers compete for jobs?**

### Live Demo

- **Dashboard:** https://nexus-demo-mcic.onrender.com/
- **Repository:** https://github.com/dharshini0107/NEXUS

The public dashboard provides read-only visibility into job activity and aggregate queue statistics. Job-management operations and metrics remain protected by bearer-token authentication.

### Tech Stack

- **Language:** Go
- **Databases:** PostgreSQL, SQLite
- **Deployment:** Docker, Docker Compose, Render
- **Testing:** Go testing, PostgreSQL integration tests, GitHub Actions CI
- **Frontend:** HTML, CSS, JavaScript

## Public Dashboard

NEXUS includes a public, read-only dashboard for viewing job-processing activity.

### Public endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/v1/public/overview` | Aggregate job statistics |
| GET | `/v1/public/jobs` | Recent job records |

The public API exposes an allowlisted set of job metadata rather than internal job payloads or execution details.

### Dashboard Preview

![NEXUS Dashboard](image.png)

### Protected endpoints

Job-management operations and metrics require bearer-token authentication.

| Method | Endpoint | Authentication |
|---|---|---|
| GET | `/v1/jobs` | Bearer token |
| GET | `/v1/jobs/{id}` | Bearer token |
| GET | `/v1/jobs/dead` | Bearer token |
| GET | `/v1/jobs/dead/page` | Bearer token |
| POST | `/v1/jobs` | Bearer token |
| POST | `/v1/jobs/{id}/retry` | Bearer token |
| DELETE | `/v1/jobs/{id}` | Bearer token |
| GET | `/metrics` | Bearer token |

The dashboard does not expose job creation, cancellation, retry, dead-letter management, or metrics controls to public visitors.

### Key Engineering Concepts

- Durable job persistence
- Concurrent job claiming
- Lease management, heartbeats, and fencing tokens
- Retry handling with exponential backoff
- Idempotency and request fingerprinting
- Scheduled execution
- Dead-letter handling and recovery
- Graceful worker shutdown
- API authentication and resource limits

## Architecture

NEXUS supports three runtime roles:

| Role | Responsibility |
|---|---|
| `all` | API and worker pool in one process |
| `api` | HTTP API and queue metrics |
| `worker` | Job execution and worker metrics |

The default role is `all`.

Independent API and worker deployments require PostgreSQL and share
the same database. SQLite is supported for local development in
combined mode.

### System components

- **API process:** Accepts job requests, validates input, and exposes
  job-management endpoints.
- **Worker process:** Claims eligible jobs and executes registered
  handlers.
- **Storage layer:** Provides SQLite and PostgreSQL implementations
  of the job storage interface.
- **Lease management:** Uses heartbeats and fencing tokens to protect
  job ownership and recover abandoned work.
- **Observability:** Exposes health, readiness, and Prometheus metrics.

## Features

- SQLite and PostgreSQL storage backends
- Concurrent job claiming
- PostgreSQL `FOR UPDATE SKIP LOCKED`
- Lease heartbeats and fencing tokens
- Retry handling with exponential backoff
- Dead-letter queue and manual retry
- Scheduled jobs
- Idempotency keys and request fingerprints
- Job cancellation
- Graceful shutdown
- Bearer-token authentication
- Health and readiness endpoints
- Prometheus-compatible metrics
- Worker recovery after process interruption
- Structured JSON logging
- Storage and worker benchmarks

## Requirements

- Go 1.27.4 or compatible
- PostgreSQL 18 for split deployment
- Docker and Docker Compose for container deployment

## Local development

Run the combined application with SQLite:

```powershell
$env:NEXUS_ROLE = "all"
$env:NEXUS_API_TOKEN = "replace-with-a-random-token-of-at-least-32-bytes"

go run ./cmd/api
```

The SQLite database is created at:

```text
data/nexus.db
```

The application listens on port `8080` by default.

## Runtime configuration

| Variable | Description | Default |
|---|---|---|
| `NEXUS_ROLE` | Runtime role: `all`, `api`, or `worker` | `all` |
| `NEXUS_DATABASE_URL` | PostgreSQL connection URL | SQLite in `all` mode |
| `NEXUS_API_TOKEN` | Bearer authentication token; minimum 32 bytes | Required |
| `NEXUS_ADDR` | API listen address | `:8080` |
| `NEXUS_METRICS_ADDR` | Worker metrics listen address | `:9091` |
| `NEXUS_WORKER_CONCURRENCY` | Worker goroutine count (1–256) | `3` |
| `NEXUS_MAX_REQUEST_BYTES` | Maximum create-job HTTP request body (1 KiB–10 MiB) | `65536` |
| `NEXUS_MAX_QUEUED_JOBS` | Maximum queued jobs; `0` disables the cap | `0` |
| `NEXUS_TERMINAL_RETENTION_DAYS` | Delete completed/dead/cancelled jobs older than this many days; `0` disables cleanup | `0` |
| `NEXUS_WORKER_POLL_INTERVAL` | Idle worker polling interval | `500ms` |
| `NEXUS_JOB_TIMEOUT` | Maximum handler execution time | `30s` |
| `NEXUS_LEASE_DURATION` | Job ownership lease duration | `30s` |
| `NEXUS_HEARTBEAT_INTERVAL` | Worker lease heartbeat interval; must be shorter than lease | `10s` |
| `NEXUS_WORKER_DRAIN_TIMEOUT` | Maximum wait for active jobs during graceful worker shutdown | `40s` |
| `NEXUS_DB_MAX_OPEN_CONNS` | PostgreSQL maximum open connections (1–500) | `20` |
| `NEXUS_DB_MAX_IDLE_CONNS` | PostgreSQL maximum idle connections; cannot exceed open limit | `5` |

Split API and worker roles require `NEXUS_DATABASE_URL`.

Use a URL-encoded password when it contains reserved URL characters.

## Runtime modes

### Combined mode

```powershell
$env:NEXUS_ROLE = "all"
go run ./cmd/api
```

Runs the API and worker pool in one process. SQLite or PostgreSQL
can be used.

### API-only mode

```powershell
$env:NEXUS_ROLE = "api"
$env:NEXUS_DATABASE_URL = "postgres://user:password@localhost:5432/nexus?sslmode=disable"
go run ./cmd/api
```

Runs only the HTTP API. PostgreSQL is required.

### Worker-only mode

```powershell
$env:NEXUS_ROLE = "worker"
$env:NEXUS_DATABASE_URL = "postgres://user:password@localhost:5432/nexus?sslmode=disable"
go run ./cmd/api
```

Runs the worker pool and its separate metrics/health listener.
PostgreSQL is required.

## HTTP endpoints

| Method | Endpoint | Authentication |
|---|---|---|
| GET | `/healthz` | Public |
| GET | `/readyz` | Public |
| GET | `/metrics` | Bearer token |
| POST | `/v1/jobs` | Bearer token |
| GET | `/v1/jobs/{id}` | Bearer token |
| GET | `/v1/jobs/dead` | Bearer token |
| POST | `/v1/jobs/{id}/retry` | Bearer token |
| DELETE | `/v1/jobs/{id}` | Bearer token |

In worker-only mode, health and readiness are served on the metrics
listener. Its `/metrics` endpoint requires bearer authentication.

### Authentication

Send the API token using the Authorization header:

```http
Authorization: Bearer YOUR_API_TOKEN
```

Health and readiness endpoints are public. Job-management endpoints
and metrics require authentication.

## Docker Compose deployment

Create a local environment file:

```powershell
Copy-Item .env.example .env
```

Edit `.env` and replace all placeholder values.

Use a strong, URL-safe PostgreSQL password and a randomly generated
API token containing at least 32 bytes.

Start the services:

```powershell
docker compose up --build -d
```

Inspect service status:

```powershell
docker compose ps
```

View service logs:

```powershell
docker compose logs -f api worker
```

Stop the services:

```powershell
docker compose down
```

PostgreSQL data is persisted in the `postgres_data` volume.

The Compose configuration exposes the API on port `8080`. The
worker metrics port is not published to the host by default.

The Compose configuration uses `sslmode=disable` for its private
local network. Use verified TLS for external database connections.

## Testing

Run the complete test suite:

```powershell
go test -count=1 ./...
```

Run PostgreSQL integration tests by setting the test database URL:

```powershell
$env:NEXUS_TEST_DATABASE_URL = "postgres://user:password@localhost:5432/nexus_test?sslmode=disable"
go test -count=1 ./...
```

For local PostgreSQL testing, use a dedicated test database or
isolated schema. Do not point integration tests at production data.

Run static analysis:

```powershell
go vet ./...
```

Build all packages:

```powershell
go build ./...
```

Run race detection where CGO and a suitable C compiler are available:

```powershell
go test -race -count=1 ./...
```

Run benchmarks:

```powershell
go test -run '^$' -bench . -benchmem ./...
```

PostgreSQL benchmarks require `NEXUS_TEST_DATABASE_URL`.

## CI

The GitHub Actions workflow runs:

- Go formatting validation
- Tests with the race detector
- PostgreSQL integration tests
- `go vet`
- Application build
- Docker image build

## Security considerations

- API routes require bearer authentication except health and
  readiness endpoints.
- Worker metrics require bearer authentication.
- API tokens must contain at least 32 bytes.
- Do not commit `.env` files, credentials, or production tokens.
- Restrict access to metrics endpoints at the network level.
- Configure TLS when connecting to databases outside a trusted
  private network.
- Use a dedicated database user with appropriate permissions.

## Current limitations

- Database schema initialization currently happens during
  application startup.
- A versioned schema migration framework is not included.
- The included report-generation handler is an example workload,
  not a production report-generation service.
- Worker handlers must respect context cancellation for graceful
  shutdown to complete within the configured timeout.

## Project status

NEXUS is an engineering project focused on durable job execution,
concurrency control, backend reliability, and distributed worker
architecture.

Performance measurements are local benchmark results and should
not be interpreted as production capacity guarantees.


## Resource safety and retention

`NEXUS_MAX_QUEUED_JOBS` applies atomically to new queued-job admissions in the storage layer. PostgreSQL uses a transaction-scoped advisory lock so concurrent API replicas share the same admission limit. All API replicas must use the same `NEXUS_MAX_QUEUED_JOBS` value. Idempotent replays remain available when the queue is full. A full queue returns HTTP `503`; callers should retry with backoff. The limit counts scheduled jobs as queued.

`NEXUS_MAX_REQUEST_BYTES` bounds the entire job-creation request body. `NEXUS_WORKER_CONCURRENCY` controls the worker pool size. Worker timing values are configurable; keep the heartbeat interval comfortably below the lease duration. On shutdown, the runtime stops new claims and lets active handlers finish or hit their job timeout, bounded by `NEXUS_WORKER_DRAIN_TIMEOUT`. Handlers should honor their context deadline.

The original `GET /v1/jobs/dead` endpoint remains unchanged. `GET /v1/jobs/dead/page?limit=50` adds keyset pagination and returns `items` plus `next_cursor`; pass the cursor back as `?cursor=...` to fetch the next page. The maximum page size is 100.

Terminal retention is disabled by default. When enabled, a background task deletes up to 1,000 terminal jobs per batch, then repeats hourly. Retention age is measured from `terminal_at`, the time the job entered a terminal state (completed, dead, or cancelled), not from creation time. Retried jobs clear this timestamp until they become terminal again. Existing terminal rows from older schemas have an unknown terminal time and are deliberately retained rather than assigned an unsafe guessed timestamp. Export/archive records before enabling deletion if audit history is required. Cleanup runs in each application process; concurrent cleanup attempts are safe but may result in one process finding no rows to delete.

### Operational recovery

- **Queue returns 503:** inspect queue depth and worker availability; scale workers or raise the queue limit only after checking database capacity. Retry clients with exponential backoff and jitter.
- **Database unavailable:** `/healthz` remains a process liveness check; `/readyz` reports storage readiness. Restore PostgreSQL and allow workers to resume bounded claim retries.
- **Worker interrupted:** running jobs remain protected by leases. A replacement worker reclaims expired work; handlers should be idempotent because execution is at-least-once.
- **Retention enabled accidentally:** stop all NEXUS processes immediately. Deleted terminal rows are not recoverable from NEXUS; restore from database backup if needed.
- **Graceful shutdown timeout:** investigate handlers that ignore context cancellation or exceed the configured job timeout. Do not assume a timed-out handler was safely stopped; lease recovery and fencing protect storage state, not external side effects.
