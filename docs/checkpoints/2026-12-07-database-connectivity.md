# Database connectivity checkpoint — December 7, 2026

## Scope & branch relationship

Phase 02 database connectivity, runtime schema verification, health readiness, and graceful shutdown on branch **`feat/database-connectivity`**, stacked directly on unmerged **PR #26 (`feat/postgres-foundation` @ `665d1fa`)**:

- **Configuration (`internal/config/db.go`, `.env.example`)**: `DatabaseConfig`, `LoadDatabaseConfig`, `LoadDatabaseConfigFrom`, `RedactDatabaseURL`, `LogValue`/`LogAttrs` (`json:"-"`), and fail-fast bounds for `FLOWCORE_DATABASE_URL` + 8 `FLOWCORE_DB_*` pool/timeout settings.
- **PostgreSQL store (`internal/store/postgres/`)**:
  - `pool.go`: `pgx/v5` (`v5.13.0`) + `pgxpool` (`puddle/v2` `v2.2.3`) with `application_name=flowcore`, Option B non-blocking `New`, idempotent `Close`, `Stats`, `Timeouts`, `WithQueryTimeout`, `WithHealthTimeout`, `Ping`.
  - `schema.go`: read-only `VerifySchema` verifying `flowcore` schema, all 4 tables, least-privilege permissions (`has_schema_privilege`, `has_table_privilege`), and `flowcore.schema_migrations` ledger/checksums against `migrations.Expected()` (exported in `23bae88`).
  - `health.go`: `MarkShuttingDown`, `IsShuttingDown`, and single-flight `CheckReadiness` coalescing concurrent callers without stale caching.
  - `errors.go`: `Error`, `ClassifyError`, `ReasonOf`, `SQLState`, `IsRetryable`, and driver secret wrapper stripping (`*pgconn.ConnectError`, `*pgconn.ParseConfigError`).
- **HTTP & lifecycle (`internal/api/health.go`, `cmd/flowcore/main.go`)**:
  - `GET /health/live` (`200 {"status":"alive"}`, ignores DB outages) and `GET /health/ready` (`200 {"status":"ready"}` or `503 {"status":"not_ready","reason":"<reason>"}` with `Cache-Control: no-store` and `readinessTracker` transition logging).
  - Option B startup probe + ordered shutdown (`store.MarkShuttingDown()` -> `srv.Shutdown()` -> `store.Close()`).
- **CI, demos, and integration tests**: `scripts/phase02-demo.sh`, `scripts/phase02-demo.ps1`, `scripts/phase02-ci-integration.sh`, `.github/workflows/ci.yml`, `internal/store/postgres/integration_test.go`, `internal/api/integration_test.go`, `cmd/flowcore/acceptance_test.go`.

## Verification evidence

### CI & remote status

- **PR #26 (`feat/postgres-foundation` @ `665d1fa`)**: GitHub Actions CI passed (`verify` on `ubuntu-latest` + `windows-latest`, and `PostgreSQL integration` on `postgres:18.7`).
- **`feat/database-connectivity`**: Not pushed yet at checkpoint time; remote GitHub Actions CI run URLs (`scripts/phase02-ci-integration.sh` against `postgres:18.7`) will be appended after pushing the PR.

### Local verification results (`feat/database-connectivity`)

- **Toolchain & static/unit checks (Go `1.27.4 windows/amd64`)**:
  - `gofmt -l .` -> clean (0 files)
  - `go vet ./...` -> exit `0`
  - `go test ./...` -> all packages PASS (`cmd/flowcore`, `internal/api`, `internal/config`, `internal/store/postgres`, `migrations`)
  - `go build ./...` -> exit `0`
  - `go test -tags=integration -run='^$' ./...` -> exit `0` (all integration tests compile cleanly)
  - `go run golang.org/x/vuln/cmd/govulncheck@latest ./...` -> exit `0` (`No vulnerabilities found.`)
- **Real PostgreSQL `18.6` (`windows/amd64`) integration & acceptance suite (`FLOWCORE_INTEGRATION_TEST=1`)**:
  - All **`DB-001` through `DB-023`** integration & acceptance tests passed with zero skipped tests (`internal/store/postgres/integration_test.go`, `internal/api/integration_test.go`, `cmd/flowcore/acceptance_test.go`).
  - **16-step compiled binary outage & restart recovery** (`TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step` + real `pg_ctl stop -m fast` / `pg_ctl start` cycle):
    - Unmigrated DB -> `/health/live` `200 alive`, `/health/ready` `503 schema_missing`
    - External `cmd/migrate` -> `/health/ready` transitions automatically to `200 ready`
    - Outage (`pg_ctl stop` / TCP proxy break) -> `/health/ready` `503 database_unavailable`, `/health/live` stays `200 alive`
    - Recovery (`pg_ctl start` / TCP proxy resume) -> `/health/ready` recovers automatically to `200 ready`
    - Graceful `CTRL_BREAK_EVENT` -> exit `0` with `0` leaked sessions in `pg_stat_activity` (`DB-021`).

## Section 27 resource efficiency baseline

Measured on PostgreSQL `18.6` (`windows/amd64`), Go `1.27.4`, Intel Core i5-6200U @ 2.30GHz, 7.9 GB RAM:

| Measurement | Scope / Samples | Result |
|---|---|---|
| Store `conn_establish` | `postgres.New` + `Ping` + `Close` (20x) | `65.73 ms/op` (`p50 = 46.36 ms`, `p95 = 153.7 ms`, `116351 B/op`, `488 allocs/op`) |
| Store `readiness_check` | `Store.CheckReadiness` (200x) | `0.894 ms/op` (`p50 = 0.654 ms`, `p95 = 1.663 ms`, `22508 B/op`, `86 allocs/op`) |
| Store `pool_acquire_release` | `Pool.Acquire` + `Release` (200x) | `216.0 ns/op` (`11 B/op`, `0 allocs/op`) |
| `flowcore.exe` idle RSS | Compiled binary process memory | `WorkingSet64 = 53.69 MB`, `PrivateMemorySize64 = 46.19 MB` (`57.85 MB` WorkingSet post-load) |
| Active PostgreSQL connections at idle | `MaxConns=10`, `MinConns=0` | `1` (down from `10` max; `0` after clean shutdown) |
| `/health/live` HTTP latency | 200 requests | `p50 = 0.902 ms`, `p95 = 1.682 ms`, `max = 3.11 ms` |
| `/health/ready` HTTP latency | 200 requests against PG `18.6` | `p50 = 1.949 ms`, `p95 = 3.308 ms`, `max = 5.061 ms` |
| Real `pg_ctl stop -m fast` outage detection | Real server stop -> `503 database_unavailable` | `373.08 ms` total including `pg_ctl stop` (TCP proxy hard break: `2.76 ms`) |
| Real `pg_ctl start` recovery | Real server start -> `200 ready` | `612.81 ms` total including `pg_ctl start` (`141.62 ms` probe recovery after start; TCP proxy resume: `88.81 ms`) |
| Graceful shutdown (`CTRL_BREAK_EVENT` -> exit `0`) | After `pg_ctl` cycle / unreachable DB acceptance | `18.26 ms` after `pg_ctl` cycle (`3.50 ms` / `5.00 ms` unreachable DB); `0` leaked PG sessions (`DB-021`) |
| Concurrent `/health/ready` cap (`DB-023`) | 50 concurrent requests with `MaxConns=5` | `50/50` HTTP `200 ready`, `pg_stat_activity <= 5` |

## Unimplemented / deferred scope (strict Phase 02 boundary)

- **Not implemented**: job submission (`POST /v1/jobs`), job/task status APIs, `SKIP LOCKED` task claiming, `cmd/worker` / `internal/engine`, execution handlers, bounded retries, leases, heartbeats, or lease-expiry recovery.
- **No throughput claims**: Phase 02 measurements cover database connectivity, pool overhead, readiness probing, outage/restart detection, and shutdown only — no job execution throughput or 1,000-task benchmark has been executed.
