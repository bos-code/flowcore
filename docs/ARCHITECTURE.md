# Architecture

## Current Phase 03 architecture (`feat/durable-job-management`)

FlowCore is a single Go `1.27.4` module (`github.com/bos-code/flowcore`) using `github.com/jackc/pgx/v5` (`v5.13.0`) and `github.com/jackc/puddle/v2` (`v2.2.3`) for runtime PostgreSQL connectivity and durable job/task persistence, alongside a `psql`-backed schema migration CLI.

### Implemented package layout

- `cmd/flowcore` (`main.go`, `main_test.go`, `acceptance_test.go`, `phase03_acceptance_test.go`):
  - Server process entrypoint (`main` -> `run`).
  - Loads and validates `config.ListenAddr()`, `config.LoadDatabaseConfig()`, and `config.LoadLimitsConfig()` fail-fast before binding TCP.
  - Owns `*postgres.Store` lifecycle, logs `dbCfg.LogAttrs()` and `limitsCfg.LogAttrs()`, executes Option B startup readiness probe, mounts `api.NewServerHandler` (`/health/live`, `/health/ready`, `POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks`) with `http.Server` timeouts (`ReadHeaderTimeout: 5s`, `ReadTimeout: 10s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `MaxHeaderBytes: 16 << 10`), and performs ordered graceful shutdown (`defaultShutdownTimeout = 5s`).
- `cmd/migrate` (`main.go`):
  - Standalone CLI that invokes `migrations.Apply(ctx, os.Stdout, os.Stderr)` with a 5-minute timeout to apply embedded forward-only SQL migrations via `psql`.
- `internal/config` (`config.go`, `db.go`, `limits.go`, `*_test.go`):
  - `ListenAddr`: validates literal loopback IP and port (`1..65535`).
  - `DatabaseConfig`, `LoadDatabaseConfig`, `LoadDatabaseConfigFrom`, `RedactDatabaseURL`: fail-fast parsing, bounded pool/timeout invariants, and credential redaction (`json:"-"`, `String`, `SanitizedSummary`, `LogValue`, `LogAttrs`).
  - `LimitsConfig`, `DefaultLimitsConfig`, `LoadLimitsConfig`, `LoadLimitsConfigFrom`, `Validate`, `LogValue`, `LogAttrs`: fail-fast bounds for HTTP body size, tasks per job, JSONB payload bytes, idempotency key bytes, task type bytes, default page limit, and max page limit.
- `internal/domain` (`uuid.go`, `job.go`, `fingerprint.go`, `validate.go`, `domain_test.go`):
  - `UUID`: RFC 4122 / RFC 9562 128-bit identifier with allocation-free canonical `ParseUUID` / `String`, `NewUUIDv4`, and lock-minimized monotonic `NewUUIDv7` / `NewBatchUUIDv7` (`unix_ts_ms | ver=7 | monotonic 12-bit rand_a | var=10 | 62-bit crypto/rand rand_b`).
  - `JobSubmission`, `AcceptedJob`, `TaskSpec`, `TaskCounts`, `JobProgress`, `TaskSummary`, `TaskListQuery`, `TasksPage`, `ValidationError`, `DeriveJobStatus`, `ComputeProgressPercent`, `ValidateTaskCounts`.
  - `CanonicalizeJSON`, `EstimatePGJSONBTextBytes`, `ComputeRequestFingerprint` (length-prefixed SHA-256 over `"flowcore:job-submission:v1"` + normalized job/task fields).
  - `NormalizeAndValidateSubmission`, `ValidateTaskListQuery`.
- `internal/store/postgres` (`pool.go`, `schema.go`, `health.go`, `errors.go`, `jobs.go`, `*_test.go`, `*integration_test.go`):
  - `Store`: owns a bounded `*pgxpool.Pool` (`application_name=flowcore`) and `Timeouts{Connect, Query, Health}`.
  - `New`, `Close`, `IsClosed`, `Pool`, `Timeouts`, `Stats`, `WithQueryTimeout`, `WithHealthTimeout`, `Ping`.
  - `VerifySchema`: read-only runtime check of schema, required tables, least-privilege permissions, and migration ledger checksums against `migrations.Expected()`.
  - `MarkShuttingDown`, `IsShuttingDown`, `CheckReadiness`: shutdown gating and single-flight readiness probe coalescing.
  - `Error`, `NewError`, `ClassifyError`, `ReasonOf`, `SQLState`, `IsRetryable`: SQLSTATE classification, driver secret stripping, and application sentinels `ErrIdempotencyConflict` / `ErrJobNotFound` (which never map to readiness failures).
  - `CreateJob`, `GetJobProgress`, `ListJobTasks`: transactional job + `unnest` task persistence with concurrency-safe `ON CONFLICT (idempotency_key) DO NOTHING`, single-query aggregate progress, and 5-status `UNION ALL Merge Append` keyset pagination over `tasks_job_status_idx`.
- `internal/api` (`health.go`, `jobs.go`, `errors.go`, `*_test.go`, `*integration_test.go`):
  - `ReadinessChecker` (`CheckReadiness`) and `JobStore` (`CreateJob`, `GetJobProgress`, `ListJobTasks`) interfaces.
  - `Handler()`, `NewHandler(checker, log)` (health-only surface), and `NewServerHandler(ServerDependencies)` (health + `/v1/jobs*` endpoints).
  - Request-scoped `X-Request-Id` propagation/generation (`resolveRequestID`), `http.MaxBytesReader` + strict JSON decoding, structured `APIErrorResponse` envelope (`errors.go`), and per-request structured `slog` logging (`request_id`, `operation`, `duration_ms`, `outcome`, `status_code`, `job_id`, `task_count`, `error_category`) without logging raw payloads or DSN credentials.
- `migrations` (`0001_execution.sql`, `migrate.go`, `migrate_test.go`, `integration_test.go`):
  - Embedded SQL migrations, `Apply`, and `Expected() ([]ExpectedMigration, error)`.

### Target packages (NOT yet implemented — deferred to Phase 04+)

`cmd/worker`, `internal/engine`, `internal/worker`, `sdk/go`, and `examples` are **not implemented** in Phase 03. Phase 03 provides durable job submission, idempotency, job progress, and task pagination only; there is no `SKIP LOCKED` task claiming, worker execution loop, lease heartbeat/expiry sweeper, or retry scheduler yet.

## Key runtime flows

### Pool ownership and Option B non-blocking HTTP startup

1. `cmd/flowcore` validates `config.ListenAddr()`, `config.LoadDatabaseConfig()`, and `config.LoadLimitsConfig()` synchronously before constructing `Store` or binding any TCP port. Invalid configuration exits non-zero immediately without binding HTTP or leaking DSN credentials.
2. `postgres.New(ctx, dbCfg)` validates `DatabaseConfig`, configures `pgxpool.Config`, sets `RuntimeParams["application_name"] = "flowcore"`, and constructs `*pgxpool.Pool` via `pgxpool.NewWithConfig` without blocking on live PostgreSQL reachability (Option B startup).
3. `cmd/flowcore` logs sanitized pool and resource limit attributes (`dbCfg.LogAttrs()`, `limitsCfg.LogAttrs()`), executes a single bounded startup probe (`store.WithHealthTimeout` + `store.CheckReadiness`), logs either `"database connected and schema verified"` or `"database startup probe not ready"` with sanitized `reason`, and binds the loopback HTTP listener.
4. While PostgreSQL is down or unmigrated, `/health/live` stays `200 {"status":"alive"}` and `/health/ready` returns `503 {"status":"not_ready","reason":"..."}`, recovering automatically to `200 {"status":"ready"}` once PostgreSQL and migrations are ready.

### Durable job submission & concurrency-safe idempotency (`POST /v1/jobs`)

1. `handleSubmitJob` resolves/validates `X-Request-Id`, enforces `Content-Type: application/json` (`415`), bounds body size with `http.MaxBytesReader` (`413`), and decodes a single strict JSON object (`DisallowUnknownFields` + trailing-token check -> `400 invalid_json`).
2. `domain.NormalizeAndValidateSubmission` validates `Idempotency-Key` header/body equivalence, task count, task types, `max_attempts`, canonical JSON payloads, and estimated PostgreSQL `jsonb::text` size against `LimitsConfig`, mints monotonic RFC 9562 UUIDv7 IDs for the job and tasks, and computes the SHA-256 `RequestHash`.
3. `Store.CreateJob` runs in a `READ COMMITTED` transaction bounded by `WithQueryTimeout`:
   - Executes `INSERT INTO flowcore.jobs ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, created_at`.
   - On insert win: bulk-inserts all tasks in one statement via `unnest($1::uuid[], ...)` and commits before returning `201 Created` (`Location: /v1/jobs/<id>`). Any constraint failure or cancellation rolls back the entire transaction (zero orphan job rows).
   - On `ErrNoRows` conflict: reads existing `request_hash`; if unequal, returns `ErrIdempotencyConflict` (`409`); if equal, aggregates current task counts and returns `200 OK` (`deduplicated: true`).

### Single-flight readiness probing

`Store.CheckReadiness(ctx)` avoids both stale cached readiness results and database probe storms under concurrent health checks:

- Concurrent callers arriving while a probe is active coalesce onto the same `inFlightReadiness` (`*readinessCall`) goroutine.
- Sequential calls always execute a fresh live probe (`Ping` + `VerifySchema`).
- The shared probe executes under `store.WithHealthTimeout(context.Background())` so one caller canceling its HTTP request does not abort the shared probe for other callers.

### Ordered graceful shutdown

On `os.Interrupt` or `syscall.SIGTERM`:

1. `store.MarkShuttingDown()` flips `/health/ready` immediately to `503 {"status":"not_ready","reason":"shutting_down"}` while `/health/live` stays `200 alive` and in-flight job/read handlers continue using the pool until drain completes.
2. `srv.Shutdown(shutdownCtx)` drains active HTTP requests up to `defaultShutdownTimeout` (`5s`), falling back to `srv.Close()` on deadline expiration.
3. Wait for `srv.Serve` goroutine completion.
4. `store.Close()` idempotently closes `*pgxpool.Pool` after HTTP draining finishes, guaranteeing `0` leaked PostgreSQL sessions (`pg_stat_activity`).

## Target invariants (Phase 04+ worker execution baseline)

When the execution engine and workers are built in Phase 04+: at most one currently valid claim per task; expired attempts cannot mutate state; retries bounded; terminal outcomes immutable; no exactly-once claim. Phase 03 already enforces atomic acceptance of job and tasks and consistent persisted snapshot progress derivation. See [decisions](DECISIONS.md) and [execution model](EXECUTION_MODEL.md).
