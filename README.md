# FlowCore

Self-hostable durable background job and workflow execution infrastructure, built in Go.

[![CI](https://github.com/bos-code/flowcore/actions/workflows/ci.yml/badge.svg)](https://github.com/bos-code/flowcore/actions/workflows/ci.yml)

**Status: early development.** Phases 00–03 are merged on `main` (scaffold, PostgreSQL schema and migrations, connectivity and readiness, durable job submission with idempotency, progress and task pagination). **No worker execution is implemented yet**: task claiming, leases, heartbeats, retries, lease recovery and worker processes are Phase 04 ([spec](docs/phases/PHASE_04.md)). Current CI and merge state: [docs/STATUS.md](docs/STATUS.md).

## Why FlowCore?

Applications should be able to submit long-running work, receive a tracking ID, and recover interrupted tasks without rebuilding execution infrastructure. Intended use cases include bulk imports, reports, batch processing, and multi-stage workflows.

## Architecture (Phase 03 implemented vs target)

```mermaid
flowchart LR
  Client --> API["Go API server (cmd/flowcore)"]
  API -->|"/health/live, /health/ready"| API
  API -->|"/v1/jobs, /v1/jobs/{id}, /v1/jobs/{id}/tasks"| API
  API -->|"pgxpool (Phase 02–03)"| DB[(PostgreSQL 18)]
  Migrate["cmd/migrate (psql)"] -->|"DDL + ledger"| DB
  WorkerA["Worker A (Phase 04+)"] -.-> API
  WorkerB["Worker B (Phase 04+)"] -.-> API
```

The server coordinates work and durably persists jobs and queued tasks; future workers (Phase 04+) will claim and execute application-defined handlers. PostgreSQL is the durable source of truth. Planned execution delivery is at-least-once, not exactly-once; external side effects must be idempotent.

## Quick start (Phase 03)

Requirements: Go `1.27.5` (matching `go.mod`), Docker Compose (for `postgres:18.7`) or native PostgreSQL 18, and `psql` on `PATH` (for `cmd/migrate`).

1. **Configure local environment** (never commit `.env` or real secrets):

   ```sh
   cp .env.example .env
   ```

   Edit `.env` to set a unique local `FLOWCORE_DB_PASSWORD`, and keep `PGPASSWORD` and `<password>` in `FLOWCORE_DATABASE_URL` aligned with it.

2. **Start PostgreSQL and apply migrations**:

   ```sh
   docker compose up -d --wait postgres
   set -a && . ./.env && set +a
   go run ./cmd/migrate
   ```

   On Windows PowerShell, set the `.env` variables in your process environment (or run the automated demo script below).

3. **Run unit verification checks**:

   ```sh
   gofmt -l .
   go vet ./...
   go test ./...
   go build ./...
   go test -tags=integration -run='^$' ./...
   ```

4. **Start the server and exercise Phase 03 endpoints**:

   ```sh
   go run ./cmd/flowcore
   ```

   In a second terminal (use `curl.exe` on Windows):

   ```sh
   curl -i http://127.0.0.1:8080/health/live
   curl -i http://127.0.0.1:8080/health/ready

   # Submit a durable job (HTTP 201 on first create, HTTP 200 deduplicated=true on replay)
   curl -i -X POST http://127.0.0.1:8080/v1/jobs \
     -H 'Content-Type: application/json' \
     -d '{"idempotency_key":"demo-job-1","tasks":[{"type":"email.send","payload":{"to":"user@example.com"}}]}'

   # Inspect job progress and cursor-paginated task summaries
   curl -i http://127.0.0.1:8080/v1/jobs/<job_id>
   curl -i 'http://127.0.0.1:8080/v1/jobs/<job_id>/tasks?limit=100'
   ```

   - Before migrations: `/health/live` returns `200 {"status":"alive"}` and `/health/ready` returns `503 {"status":"not_ready","reason":"schema_missing"}` (Option B non-blocking startup).
   - After `go run ./cmd/migrate`: `/health/ready` automatically transitions to `200 {"status":"ready"}`.
   - `FLOWCORE_LISTEN_ADDR` accepts literal loopback IPs only (`127.0.0.1:8080` default); stop cleanly with `Ctrl+C` / `SIGTERM`.

5. **Reproducible end-to-end Phase 03 demo (22 steps)** (isolated Compose project, zero developer volume impact):

   ```sh
   bash scripts/phase03-demo.sh
   ```

   Or on Windows PowerShell (5.1 and 7+):

   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts/phase03-demo.ps1
   ```

   *(Phase 02 readiness/outage-only demo scripts remain available at `scripts/phase02-demo.sh` and `scripts/phase02-demo.ps1`.)*

## Configuration summary

See [`.env.example`](.env.example), [docs/DATABASE.md](docs/DATABASE.md), and [docs/API.md](docs/API.md) for full details and bounds:

- **HTTP server**: `FLOWCORE_LISTEN_ADDR` (default `127.0.0.1:8080`, literal loopback IP required).
- **Runtime PostgreSQL pool (`cmd/flowcore`)**: `FLOWCORE_DATABASE_URL` (required), `FLOWCORE_DB_MAX_CONNS` (`10`), `FLOWCORE_DB_MIN_CONNS` (`0`), `FLOWCORE_DB_CONNECT_TIMEOUT` (`5s`), `FLOWCORE_DB_QUERY_TIMEOUT` (`5s`), `FLOWCORE_DB_HEALTH_TIMEOUT` (`2s`), `FLOWCORE_DB_MAX_CONN_LIFETIME` (`30m`), `FLOWCORE_DB_MAX_CONN_IDLE_TIME` (`5m`), `FLOWCORE_DB_HEALTH_CHECK_PERIOD` (`30s`).
- **Job submission & pagination limits (`internal/config/limits.go`)**: `FLOWCORE_MAX_REQUEST_BODY_BYTES` (`16777216` / 16 MiB), `FLOWCORE_MAX_TASKS_PER_JOB` (`5000`), `FLOWCORE_MAX_TASK_PAYLOAD_BYTES` (`65536`), `FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES` (`256`), `FLOWCORE_MAX_TASK_TYPE_BYTES` (`128`), `FLOWCORE_DEFAULT_PAGE_LIMIT` (`100`), `FLOWCORE_MAX_PAGE_LIMIT` (`200`).
- **Migration runner (`cmd/migrate`)**: standard libpq variables `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD` (or `.pgpass`).

## Documentation

Read [goals](docs/GOALS.md), [architecture](docs/ARCHITECTURE.md), [database](docs/DATABASE.md), [development](docs/DEVELOPMENT.md), [API](docs/API.md), [security model](docs/SECURITY_MODEL.md), [decisions](docs/DECISIONS.md), [requirements](docs/REQUIREMENTS.md), [test plan](docs/TEST_PLAN.md), [benchmarks](docs/BENCHMARKS.md), [defects](docs/DEFECTS.md), [status](docs/STATUS.md), [roadmap](ROADMAP.md), and [contributing](CONTRIBUTING.md).

For the independent ecosystem survey, see the [durable workflow research report](docs/research/2026-12-16-durable-workflow-research.md) and [59-repository catalog](docs/research/2026-12-16-repository-catalog.csv). The survey is a dated research snapshot, not a benchmark or a product roadmap.

Phase 03 benchmarks measure durable job/task persistence throughput only; no worker execution throughput claims or release tags exist. License selection is pending owner confirmation; public visibility is not permission to redistribute.
