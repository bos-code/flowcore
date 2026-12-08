# FlowCore

Self-hostable durable background job and workflow execution infrastructure, built in Go.

[![CI](https://github.com/bos-code/flowcore/actions/workflows/ci.yml/badge.svg)](https://github.com/bos-code/flowcore/actions/workflows/ci.yml)

**Status: early development (Phase 02 — PostgreSQL connectivity & readiness).** This repository implements the repository scaffold (Phase 00), PostgreSQL schema and transactional migration foundation (Phase 01, PR #26), and bounded `pgxpool` database connectivity, schema verification, health readiness, and graceful shutdown (Phase 02, `feat/database-connectivity`). **No job submission (`/v1/jobs`), worker claiming, execution handlers, retries, leases, or heartbeats are implemented yet.**

## Why FlowCore?

Applications should be able to submit long-running work, receive a tracking ID, and recover interrupted tasks without rebuilding execution infrastructure. Intended use cases include bulk imports, reports, batch processing, and multi-stage workflows.

## Architecture (Phase 02 implemented vs target)

```mermaid
flowchart LR
  Client --> API["Go API server (cmd/flowcore)"]
  API -->|"/health/live, /health/ready"| API
  API -->|"pgxpool (Phase 02)"| DB[(PostgreSQL 18)]
  Migrate["cmd/migrate (psql)"] -->|"DDL + ledger"| DB
  WorkerA["Worker A (Phase 03+)"] -.-> API
  WorkerB["Worker B (Phase 03+)"] -.-> API
```

The server coordinates work; future workers will execute application-defined handlers. PostgreSQL is the durable source of truth. Planned delivery is at-least-once, not exactly-once; external side effects must be idempotent.

## Quick start (Phase 02)

Requirements: Go `1.27.4` (matching `go.mod`), Docker Compose (for `postgres:18.7`) or native PostgreSQL 18, and `psql` on `PATH` (for `cmd/migrate`).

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

4. **Start the server and verify health endpoints**:

   ```sh
   go run ./cmd/flowcore
   ```

   In a second terminal (use `curl.exe` on Windows):

   ```sh
   curl -i http://127.0.0.1:8080/health/live
   curl -i http://127.0.0.1:8080/health/ready
   ```

   - Before migrations: `/health/live` returns `200 {"status":"alive"}` and `/health/ready` returns `503 {"status":"not_ready","reason":"schema_missing"}` (Option B non-blocking startup).
   - After `go run ./cmd/migrate`: `/health/ready` automatically transitions to `200 {"status":"ready"}`.
   - `FLOWCORE_LISTEN_ADDR` accepts literal loopback IPs only (`127.0.0.1:8080` default); stop cleanly with `Ctrl+C` / `SIGTERM`.

5. **Reproducible end-to-end Phase 02 demo** (isolated Compose project, zero developer volume impact):

   ```sh
   bash scripts/phase02-demo.sh
   ```

   Or on Windows PowerShell:

   ```powershell
   powershell -ExecutionPolicy Bypass -File scripts/phase02-demo.ps1
   ```

## Configuration summary

See [`.env.example`](.env.example) and [docs/DATABASE.md](docs/DATABASE.md) for full details and bounds:

- **HTTP server**: `FLOWCORE_LISTEN_ADDR` (default `127.0.0.1:8080`, literal loopback IP required).
- **Runtime PostgreSQL pool (`cmd/flowcore`)**: `FLOWCORE_DATABASE_URL` (required), `FLOWCORE_DB_MAX_CONNS` (`10`), `FLOWCORE_DB_MIN_CONNS` (`0`), `FLOWCORE_DB_CONNECT_TIMEOUT` (`5s`), `FLOWCORE_DB_QUERY_TIMEOUT` (`5s`), `FLOWCORE_DB_HEALTH_TIMEOUT` (`2s`), `FLOWCORE_DB_MAX_CONN_LIFETIME` (`30m`), `FLOWCORE_DB_MAX_CONN_IDLE_TIME` (`5m`), `FLOWCORE_DB_HEALTH_CHECK_PERIOD` (`30s`).
- **Migration runner (`cmd/migrate`)**: standard libpq variables `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, and `PGPASSWORD` (or `.pgpass`).

## Documentation

Read [goals](docs/GOALS.md), [architecture](docs/ARCHITECTURE.md), [database](docs/DATABASE.md), [development](docs/DEVELOPMENT.md), [API](docs/API.md), [security model](docs/SECURITY_MODEL.md), [decisions](docs/DECISIONS.md), [requirements](docs/REQUIREMENTS.md), [test plan](docs/TEST_PLAN.md), [status](docs/STATUS.md), [roadmap](ROADMAP.md), and [contributing](CONTRIBUTING.md).

No job execution throughput claims or release tags exist. License selection is pending owner confirmation; public visibility is not permission to redistribute.
