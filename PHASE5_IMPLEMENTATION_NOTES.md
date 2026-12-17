# NEXUS Phase 5 implementation notes

This source snapshot is based on commit `97cec4d` from the supplied archive.

## Implemented in this snapshot

- Atomic queued-job admission limits for SQLite and PostgreSQL.
  - PostgreSQL uses a transaction-scoped advisory lock to serialize admission checks across API processes.
  - Idempotent replays continue to succeed when the queue is at capacity.
  - Queue-full responses return HTTP 503 with `Retry-After: 1`.
- Configurable request/payload limits enforced both at the HTTP boundary and storage boundary.
- Configurable worker concurrency, worker polling, job timeout, lease duration, heartbeat interval, PostgreSQL pool sizes, and worker drain timeout.
- Graceful worker drain in runtime processes: stop claiming new work, allow active jobs to finish or hit their job timeout, and bound the overall drain period.
- Worker readiness now checks that a worker goroutine is running as well as checking storage availability.
- Bounded terminal-job retention for completed, dead, and cancelled jobs, disabled by default.
- Keyset pagination endpoint for dead-letter jobs: `GET /v1/jobs/dead/page?limit=50`.
- PostgreSQL idempotent-create boolean semantics aligned with SQLite and the API: `true` means newly created; `false` means replayed.
- SQLite and PostgreSQL tests for admission limits, retention, pagination, plus worker drain and runtime configuration tests.
- Compose configuration passes the new settings and gives the worker a 50-second stop grace period.
- README configuration and operational recovery guidance.

## Retention semantics

The schema does not contain a terminal-transition timestamp. Retention therefore uses `created_at`, not the time the job became terminal. Only terminal states are deleted. Queued and running jobs are never deleted by this cleanup. Retention is disabled by default; set `NEXUS_TERMINAL_RETENTION_DAYS` only after considering audit and backup requirements.

## Required validation on the development machine

Run from the NEXUS repository root with Go 1.27.4 and the local PostgreSQL test database configured:

```powershell
$env:NEXUS_TEST_DATABASE_URL = "postgres://nexus_user:YOUR_PASSWORD@localhost:5432/nexus?sslmode=disable"
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
go build ./...
```

The current execution environment could not download the Go 1.27.4 toolchain or the Go module dependencies because outbound network/DNS access is blocked. `gofmt` was applied to modified Go files, and the Compose YAML was parsed successfully, but the Go test suite, race detector, vet, and build have **not** been executed against this snapshot here. Do not mark Phase 5 complete until the commands above pass locally and CI is green.


## Retention timestamp correction

Terminal retention is measured from `terminal_at`, set when a job transitions to completed, dead, or cancelled. A retry clears the timestamp. Existing terminal rows with no known terminal transition timestamp are retained; migrations do not guess from `created_at`. SQLite adds the column through the existing additive migration helper; PostgreSQL uses `ADD COLUMN IF NOT EXISTS`.
