# Architecture

## Current Phase 02 architecture (`feat/database-connectivity`)

FlowCore is a single Go `1.27.4` module (`github.com/bos-code/flowcore`) using `github.com/jackc/pgx/v5` (`v5.13.0`) and `github.com/jackc/puddle/v2` (`v2.2.3`) for runtime PostgreSQL connectivity, alongside a `psql`-backed schema migration CLI.

### Implemented package layout

- `cmd/flowcore` (`main.go`, `main_test.go`, `acceptance_test.go`):
  - Server process entrypoint (`main` -> `run`).
  - Owns configuration loading (`config.ListenAddr`, `config.LoadDatabaseConfig`), `*postgres.Store` lifecycle, Option B startup readiness probe, `http.Server` wiring (`ReadHeaderTimeout: 5s`, `ReadTimeout: 10s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `MaxHeaderBytes: 16 << 10`), and ordered graceful shutdown (`defaultShutdownTimeout = 5s`).
- `cmd/migrate` (`main.go`):
  - Standalone CLI that invokes `migrations.Apply(ctx, os.Stdout, os.Stderr)` with a 5-minute timeout to apply embedded forward-only SQL migrations via `psql`.
- `internal/config` (`config.go`, `db.go`, `config_test.go`, `db_test.go`):
  - `ListenAddr`: validates literal loopback IP and port (`1..65535`).
  - `DatabaseConfig`, `LoadDatabaseConfig`, `LoadDatabaseConfigFrom`, `RedactDatabaseURL`: fail-fast parsing, bounded pool/timeout invariants, and credential redaction (`json:"-"`, `String`, `SanitizedSummary`, `LogValue`, `LogAttrs`).
- `internal/store/postgres` (`pool.go`, `schema.go`, `health.go`, `errors.go`, `*_test.go`, `integration_test.go`):
  - `Store`: owns a bounded `*pgxpool.Pool` (`application_name=flowcore`) and `Timeouts{Connect, Query, Health}`.
  - `New`, `Close`, `IsClosed`, `Pool`, `Timeouts`, `Stats`, `WithQueryTimeout`, `WithHealthTimeout`, `Ping`.
  - `VerifySchema`: read-only runtime check of schema, required tables, least-privilege permissions, and migration ledger checksums against `migrations.Expected()`.
  - `MarkShuttingDown`, `IsShuttingDown`, `CheckReadiness`: shutdown gating and single-flight readiness probe coalescing.
  - `Error`, `NewError`, `ClassifyError`, `ReasonOf`, `SQLState`, `IsRetryable`: SQLSTATE classification and driver secret stripping.
- `internal/api` (`health.go`, `health_test.go`, `integration_test.go`):
  - `ReadinessChecker` interface (`CheckReadiness(ctx context.Context) error`).
  - `Handler()` (nil checker) and `NewHandler(checker ReadinessChecker, log *slog.Logger)` serving `GET /health/live` and `GET /health/ready` with `Cache-Control: no-store` and `readinessTracker` transition-only structured logging.
- `migrations` (`0001_execution.sql`, `migrate.go`, `migrate_test.go`, `integration_test.go`):
  - Embedded SQL migrations, `Apply`, and `Expected() ([]ExpectedMigration, error)`.

### Target packages (NOT yet implemented — deferred to Phase 03+)

`cmd/worker`, `internal/engine`, `internal/worker`, `sdk/go`, and `examples` are **not implemented** in Phase 02. Phase 02 provides database connectivity, schema verification, and health readiness only; there is no job submission, task claiming, lease heartbeat/expiry, or execution loop yet.

## Key runtime flows

### Pool ownership and Option B non-blocking HTTP startup

1. `cmd/flowcore` validates `FLOWCORE_LISTEN_ADDR` and `DatabaseConfig` via `config.ListenAddr()` and `config.LoadDatabaseConfig()` before binding any TCP port. Invalid configuration exits non-zero immediately without binding HTTP or leaking DSN credentials.
2. `postgres.New(ctx, dbCfg)` validates `DatabaseConfig`, configures `pgxpool.Config`, sets `RuntimeParams["application_name"] = "flowcore"`, and constructs `*pgxpool.Pool` via `pgxpool.NewWithConfig`. Pool construction does **not** fail startup if PostgreSQL is unreachable or unmigrated (Option B startup).
3. `cmd/flowcore` logs sanitized pool attributes (`dbCfg.LogAttrs()`), executes a single bounded startup probe (`store.WithHealthTimeout` + `store.CheckReadiness`), logs either `"database connected and schema verified"` or a warning `"database startup probe not ready"` with sanitized `reason`, and then binds the loopback HTTP listener.
4. While PostgreSQL is down or unmigrated, `/health/live` stays `200 {"status":"alive"}` and `/health/ready` returns `503 {"status":"not_ready","reason":"..."}`, recovering automatically to `200 {"status":"ready"}` once PostgreSQL and migrations are ready.

### Single-flight readiness probing

`Store.CheckReadiness(ctx)` avoids both stale cached readiness results and database probe storms under concurrent health checks:

- Concurrent callers arriving while a probe is active coalesce onto the same `inFlightReadiness` (`*readinessCall`) goroutine.
- Sequential calls (after `inFlightReadiness` clears) always execute a fresh live probe (`Ping` + `VerifySchema`).
- The shared probe executes under `store.WithHealthTimeout(context.Background())` so a single caller canceling its HTTP request receives its own context error without aborting the shared probe for other concurrent callers.

### Ordered graceful shutdown

On `os.Interrupt` or `syscall.SIGTERM`:

1. `store.MarkShuttingDown()` sets `shuttingDown` immediately, causing subsequent or newly gated `/health/ready` calls to return `503 {"status":"not_ready","reason":"shutting_down"}` without closing the pool prematurely.
2. `srv.Shutdown(shutdownCtx)` drains active HTTP requests up to `defaultShutdownTimeout` (`5s`), falling back to `srv.Close()` on deadline expiration.
3. Wait for `srv.Serve` goroutine completion.
4. `store.Close()` idempotently closes `*pgxpool.Pool` after HTTP draining finishes, preventing in-flight handler panics or leaked PostgreSQL sessions.

## Target invariants (Phase 03+ design baseline)

When the execution engine and workers are built in Phase 03+: atomic acceptance of job and tasks; at most one currently valid claim per task; expired attempts cannot mutate state; retries bounded; terminal outcomes immutable; progress derived from a consistent persisted snapshot; no exactly-once claim. See [decisions](DECISIONS.md) and [execution model](EXECUTION_MODEL.md).
