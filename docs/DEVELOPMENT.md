# Development

Use Git, Go `1.27.5` (matching `go.mod` and CI), and Docker Compose (`postgres:18.7`) or native PostgreSQL 18 (with `psql` on `PATH`). Integration tests require PostgreSQL 18 or newer (`TEST-001`). Phase 02 uses `github.com/jackc/pgx/v5` (`v5.13.0`) and `github.com/jackc/puddle/v2` (`v2.2.3`).

## Standard checks (no database required)

```sh
gofmt -l .
go vet ./...
go test ./...
go build ./...
go test -tags=integration -run='^$' ./...
```

On Linux/macOS (and in CI on `ubuntu-latest`), also run:

```sh
go test -race ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
```

`Makefile` targets (`fmt`, `lint`, `test`, `build`, `dev`) wrap the core commands (`make fmt` runs `gofmt -w .`). Never commit `.env` or real credentials.

## Local environment setup

1. Copy `.env.example` to `.env` and set a unique `FLOWCORE_DB_PASSWORD`, keeping `PGPASSWORD` and `<password>` in `FLOWCORE_DATABASE_URL` aligned with it.
2. Start PostgreSQL 18.7 via Compose (`127.0.0.1:${FLOWCORE_DB_PORT:-5432}`):

   ```sh
   docker compose up -d --wait postgres
   ```

3. Apply schema migrations using `cmd/migrate` (reads `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD`):

   ```sh
   set -a && . ./.env && set +a
   go run ./cmd/migrate
   ```

4. Run the API server (`cmd/flowcore`, reads `FLOWCORE_LISTEN_ADDR` and `FLOWCORE_DATABASE_URL` + `FLOWCORE_DB_*`):

   ```sh
   go run ./cmd/flowcore
   ```

5. Check health endpoints (use `curl.exe` on Windows):

   ```sh
   curl -i http://127.0.0.1:8080/health/live
   curl -i http://127.0.0.1:8080/health/ready
   ```

## Reproducible Phase 02 demo

Run the automated Phase 02 operator demo (starts an isolated Compose project on `127.0.0.1:55433`, runs `flowcore` before migrations -> `503 schema_missing`, applies `cmd/migrate` -> `200 ready`, stops PostgreSQL -> `503 database_unavailable` while `/health/live` stays `200 alive`, restarts PostgreSQL -> `200 ready`, shuts down cleanly, and destroys only demo containers/volumes):

- **Linux / macOS / Git Bash**:

  ```sh
  bash scripts/phase02-demo.sh
  ```

- **Windows PowerShell (5.1 and 7+)**:

  ```powershell
  powershell -ExecutionPolicy Bypass -File scripts/phase02-demo.ps1
  ```

## Synthetic worker (`cmd/worker`, Phase 04)

`cmd/worker` runs the Go SDK with synthetic handlers for tests and demos. It reads:

| Variable | Default | Meaning |
|---|---|---|
| `FLOWCORE_API_URL` | `http://127.0.0.1:8080` | FlowCore API base URL |
| `FLOWCORE_WORKER_TOKEN` | required | Same shared token as `cmd/flowcore` |
| `FLOWCORE_WORKER_ID` | `<hostname>-<pid>-<random>` | Shown in attempt history |
| `FLOWCORE_WORKER_CONCURRENCY` | `4` | Tasks run at once (1..256) |
| `FLOWCORE_WORKER_DRAIN_TIMEOUT` | `25s` | Wait for in-flight tasks on SIGINT/SIGTERM |
| `FLOWCORE_EFFECT_DIR` | unset | Enables `synthetic.effect`; one file per task ID |

Payloads: `{"ms": n}` waits before acting (`sleep`, `flaky`, `effect`); `{"fail_attempts": n}` makes `flaky` fail attempts 1..n.

## Integration testing (real PostgreSQL 18 required)

Integration tests fail immediately (never skip) if `FLOWCORE_INTEGRATION_TEST=1` or PostgreSQL configuration is missing:

- **Containerized (Linux/CI)**:
  - `bash scripts/postgres-integration.sh` (Phase 01 migration + restart suite)
  - `bash scripts/phase02-ci-integration.sh` (Phase 02 `DB-001`..`DB-023` across `./migrations`, `./internal/store/postgres`, `./internal/api`, `./cmd/flowcore` plus live compiled-binary outage/restart cycle; fails on any `--- SKIP:` or zero passes)
- **Native PostgreSQL 18 (Windows/local)**:
  1. Initialize a disposable cluster (e.g., `initdb -D E:\flowcore-pg18 -U flowcore -A trust -E UTF8 --locale=C`), configure `listen_addresses = '127.0.0.1'` and `port = 55432`, start with `pg_ctl`, and create `flowcore_test`.
  2. Export `FLOWCORE_INTEGRATION_TEST=1`, `PGHOST=127.0.0.1`, `PGPORT=55432`, `PGUSER=flowcore`, `PGDATABASE=flowcore_test`, and `FLOWCORE_DATABASE_URL=postgres://flowcore@127.0.0.1:55432/flowcore_test?sslmode=disable` (plus `psql` on `PATH`).
  3. Run:

     ```sh
     go test -tags=integration -count=1 -v ./migrations ./internal/store/postgres ./internal/api ./cmd/flowcore
     ```

Note: CI uses `postgres:18.7` via `compose.yaml`; local Windows native verification used PostgreSQL `18.6` (`windows/amd64`).

## Section 27 resource efficiency baseline (Phase 02)

Observed baseline on `feat/database-connectivity` (PostgreSQL `18.6` `windows/amd64`, Go `1.27.4`, Intel Core i5-6200U @ 2.30GHz, 7.9 GB RAM). These measurements cover database connectivity, pool overhead, readiness probing, outage/restart detection, and shutdown only (no job execution workload exists in Phase 02):

| Metric | Scope / Conditions | Measured Value |
|---|---|---|
| Store `conn_establish` | `postgres.New` + `Ping` + `Close` (20x) | `65.73 ms/op` (`p50 = 46.36 ms`, `p95 = 153.7 ms`, `116351 B/op`, `488 allocs/op`) |
| Store `readiness_check` | `Store.CheckReadiness` (200x, warm pool) | `0.894 ms/op` (`p50 = 0.654 ms`, `p95 = 1.663 ms`, `22508 B/op`, `86 allocs/op`) |
| Store `pool_acquire_release` | `Pool.Acquire` + `Release` (200x) | `216.0 ns/op` (`11 B/op`, `0 allocs/op`) |
| `flowcore.exe` idle RSS | Compiled binary idle memory | `WorkingSet64 = 53.69 MB`, `PrivateMemorySize64 = 46.19 MB` (`57.85 MB` WorkingSet post-load) |
| Idle PostgreSQL connections | `MaxConns=10`, `MinConns=0` | `1` active session (down from `10` max; `0` after clean shutdown) |
| `/health/live` HTTP latency | 200 sequential/load requests | `p50 = 0.902 ms`, `p95 = 1.682 ms`, `max = 3.11 ms` |
| `/health/ready` HTTP latency | 200 requests against PG 18.6 | `p50 = 1.949 ms`, `p95 = 3.308 ms`, `max = 5.061 ms` |
| Real `pg_ctl stop -m fast` outage detection | Real server stop -> `503 database_unavailable` | `373.08 ms` total including `pg_ctl stop` (TCP proxy hard break: `2.76 ms`) |
| Real `pg_ctl start` recovery | Real server start -> `200 ready` | `612.81 ms` total including `pg_ctl start` (`141.62 ms` probe recovery after start; TCP proxy resume: `88.81 ms`) |
| Graceful shutdown (`CTRL_BREAK_EVENT` -> exit 0) | Real `pg_ctl` cycle / unreachable DB acceptance | `18.26 ms` after `pg_ctl` cycle (`3.50 ms` / `5.00 ms` unreachable DB); `0` leaked PG sessions (`DB-021`) |
| Concurrent `/health/ready` cap | 50 concurrent requests with `MaxConns=5` (`DB-023`) | `50/50` HTTP `200 ready`, `pg_stat_activity <= 5` |

Phase 02 does **not** implement job submission, task claiming, worker execution, leases, or retries; no job execution throughput claims apply yet.
