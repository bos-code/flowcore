# Decision register

## Phase 00 & Phase 01 baseline decisions

| ADR | Decision | Status |
|---|---|---|
| 001 | Go core, single module | Established |
| 002 | PostgreSQL as durable source of truth | Established (schema, migrations, pool connectivity, and job/task persistence queries implemented; transactional worker claim and execution queries implemented in Phase 04) |
| 003 | At-least-once execution, idempotent external effects | Established |
| 004 | REST JSON first | Established for health & job management (`/health/*`, `/v1/jobs*`); worker `/v1/workers/*` and `/v1/tasks/*` endpoints implemented in Phase 04 |
| 005 | Independent workers | Accepted (Phase 04 D2: separate processes over HTTP; see ADR-035) |
| 006 | Transactional claims using SKIP LOCKED | Accepted (Phase 04; claim SQL in PHASE_04.md §6.3, implemented in P2) |
| 007 | Derive progress from task states | Established (`GetJobProgress` single-query snapshot + `DeriveJobStatus` / `ComputeProgressPercent`) |
| 008 | Database-authoritative lease clock and fencing | Accepted (Phase 04; `clock_timestamp()` deadlines, `lease_token` fencing, D4 late-ack rule) |
| 009 | Large inputs owned by application | Established |
| 010 | Loopback-only unauthenticated prototype | Established |
| 011 | Apache-2.0 recommended; owner decision pending | Open |
| 012 | Product differentiation | Open |
| 013 | Distributed deployment | Deferred |
| 014 | Retry/timeout defaults | Accepted (Phase 04 D6: lease 30s, heartbeat 10s, 3 attempts, full-jitter backoff base 1s cap 60s, sweep 5s; `internal/config/execution.go`; unchanged after the synthetic P7 baseline; validate real workloads before tuning) |

Record rationale, alternatives, invariants, and verification evidence before changing a decision. No extra infrastructure without measured need.

---

## Phase 02 decisions (`feat/database-connectivity`)

| ADR | Decision | Status |
|---|---|---|
| 015 | Use `pgx/v5` + `pgxpool` over `database/sql` or ORMs | Accepted |
| 016 | Explicit SQL without repository or ORM bloat | Accepted |
| 017 | Bounded pool and timeout defaults with hard validation caps | Accepted |
| 018 | Option B non-blocking HTTP startup | Accepted |
| 019 | Fail-fast configuration validation before network bind | Accepted |
| 020 | No auto-migration inside the server process | Accepted |
| 021 | Runtime schema and SHA-256 ledger verification reusing `migrations.Expected()` | Accepted |
| 022 | Runtime least-privilege permission checks via catalog functions | Accepted |
| 023 | Separate `/health/live` vs `/health/ready` with single-flight probe coalescing | Accepted |
| 024 | SQLSTATE classification and credential/error sanitization | Accepted |
| 025 | Ordered shutdown gating before `store.Close()` | Accepted |
| 026 | Strict non-skipping CI PostgreSQL integration and recovery verification | Accepted |

---

### ADR-015: Use `pgx/v5` + `pgxpool` over `database/sql` or ORMs

- **Context**: Phase 02 requires a PostgreSQL driver and connection pool capable of bounded pool sizing, per-query/health deadlines, rich `*pgconn.PgError` SQLSTATE inspection, `application_name` session tagging, and clean integration with Phase 03 `SKIP LOCKED` transactions.
- **Decision**: Adopt `github.com/jackc/pgx/v5` (`v5.13.0`) and `github.com/jackc/pgx/v5/pgxpool` (backed by `github.com/jackc/puddle/v2` `v2.2.3`) directly in `internal/store/postgres`.
- **Alternatives**:
  1. Standard library `database/sql` with `lib/pq` (maintenance mode) or `pgx/v5/stdlib` adapter.
  2. ORMs (`gorm`, `ent`) or SQL code generators (`sqlc`) at the connectivity layer.
- **Rationale**: Direct `pgxpool` avoids `database/sql` wrapper overhead, exposes `pgxpool.Stat()` (`TotalConns`, `AcquiredConns`, `IdleConns`, `MaxConns`), exposes `*pgconn.PgError` SQLSTATE codes directly without reflection/type-loss, and supports PostgreSQL-specific `COPY`, `LISTEN/NOTIFY`, and `DEFERRABLE` transactions needed in Phase 03+.
- **Trade-offs**: Ties `internal/store/postgres` to `pgx/v5` types (`pgx.Row`, `pgx.Rows`, `*pgconn.PgError`) rather than generic SQL abstractions; acceptable because FlowCore explicitly targets PostgreSQL only (ADR-002).
- **Security**: Eliminates unmaintained driver risk; `govulncheck ./...` verified zero known vulnerabilities in `pgx/v5` `v5.13.0` and `puddle/v2` `v2.2.3`. Driver wrappers `*pgconn.ConnectError` and `*pgconn.ParseConfigError` must be stripped (see ADR-024).
- **Verification Evidence**: `go.mod`, `internal/store/postgres/pool.go`, `TestDB001_LiveConnectAndSelectOne`, `TestDB002_PoolConfigAndApplicationName`, `BenchmarkSection27StoreBaseline` (`pool_acquire_release` `216.0 ns/op`, `0 allocs/op`).

---

### ADR-016: Explicit SQL without repository or ORM bloat

- **Context**: FlowCore's Phase 02 store executes exact catalog, privilege, and migration ledger queries (`pg_namespace`, `to_regclass`, `has_schema_privilege`, `has_table_privilege`, `flowcore.schema_migrations`) and prepares for Phase 03 transactional state transitions.
- **Decision**: Write explicit parameterized SQL directly inside `internal/store/postgres` methods, keeping small internal interfaces (e.g., `schemaQuerier`) only where needed for deterministic unit testing.
- **Alternatives**:
  1. Generic repository interfaces per table (`JobRepository`, `TaskRepository`, `AttemptRepository`).
  2. Dynamic query builders or ORM models.
- **Rationale**: FlowCore's correctness relies on exact PostgreSQL semantics (catalog privilege checks, `DEFERRABLE` FKs, `SKIP LOCKED`, single-transaction invariants). Explicit SQL keeps queries inspectable, auditable, and free of hidden N+1 queries or ORM magic.
- **Trade-offs**: Slightly more SQL boilerplate per query; mitigated by small, single-purpose helper functions and direct unit/integration tests.
- **Security**: Static SQL strings with parameterized inputs (`$1`) eliminate SQL injection vectors in store queries.
- **Verification Evidence**: `internal/store/postgres/schema.go` (`verifySchemaWithQuerier`), `internal/store/postgres/schema_test.go` (`TestVerifySchemaWithQuerier`), `TestDB007_MigratedSchemaVerifiesCleanly`.

---

### ADR-017: Bounded pool and timeout defaults with hard validation caps

- **Context**: Unbounded connection pools or missing timeouts can exhaust PostgreSQL `max_connections` or hang HTTP handlers indefinitely during network partitions or slow queries.
- **Decision**: Define 8 pool/timeout parameters in `internal/config/db.go` with conservative defaults and hard upper/lower bounds enforced in `DatabaseConfig.Validate()`:
  - `FLOWCORE_DB_MAX_CONNS=10` (`1..256`)
  - `FLOWCORE_DB_MIN_CONNS=0` (`0..MaxConns`)
  - `FLOWCORE_DB_CONNECT_TIMEOUT=5s` (`>0..5m`)
  - `FLOWCORE_DB_QUERY_TIMEOUT=5s` (`>0..5m`)
  - `FLOWCORE_DB_HEALTH_TIMEOUT=2s` (`>0..1m` and `<= QueryTimeout`)
  - `FLOWCORE_DB_MAX_CONN_LIFETIME=30m` (`>0..24h`)
  - `FLOWCORE_DB_MAX_CONN_IDLE_TIME=5m` (`>0..MaxConnLifetime`)
  - `FLOWCORE_DB_HEALTH_CHECK_PERIOD=30s` (`>0..1h`)
- **Alternatives**:
  1. Rely on `pgxpool` library defaults with no upper bounds or cross-field invariants.
  2. Pre-allocate `MinConns > 0` by default.
- **Rationale**: `MaxConns=10` and `MinConns=0` keep idle PostgreSQL footprint minimal (`1` connection observed at idle after warmup) while bounding concurrent load. Enforcing `HealthTimeout <= QueryTimeout` and `MaxConnIdleTime <= MaxConnLifetime` prevents misconfigured timeouts from inverting health and query behavior.
- **Trade-offs**: Workloads needing >256 connections per process must adjust `MaxDBConns` in code or scale horizontally; appropriate for single-node/bounded worker control planes.
- **Security**: Caps connection-exhaustion and slowloris-style database amplification vectors (`Store.WithQueryTimeout`, `Store.WithHealthTimeout`).
- **Verification Evidence**: `internal/config/db.go`, `internal/config/db_test.go` (`TestLoadDatabaseConfigDefaults`, `TestLoadDatabaseConfigFromOverridesAndBounds`, `TestLoadDatabaseConfigValidationRejections`), `TestDB014_QueryTimeoutBoundsSlowQuery`, `TestDB015_PoolExhaustionAndRecovery`, `TestDB016_PoolSizeBoundsInPgStatActivity`.

---

### ADR-018: Option B non-blocking HTTP startup

- **Context**: During container orchestration or local restarts, `cmd/flowcore` may start before PostgreSQL finishes booting or before `cmd/migrate` applies DDL migrations.
- **Decision**: Implement Option B non-blocking startup in `postgres.New` and `cmd/flowcore`: `postgres.New` constructs `*pgxpool.Pool` without blocking on live TCP reachability; `run()` runs one bounded startup probe (`WithHealthTimeout` + `CheckReadiness`), logs a warning if unready, and binds the HTTP server immediately so `/health/live` (`200`) and `/health/ready` (`503` with reason) remain observable and recover automatically once PostgreSQL and migrations are ready.
- **Alternatives**:
  1. Option A (fail-fast exit if PostgreSQL is unreachable or unmigrated at startup).
  2. Unbounded startup retry loop before binding HTTP.
- **Rationale**: Option B prevents crash-loop backoff storms in supervisors/Docker Compose, surfaces exact readiness diagnostics (`schema_missing`, `database_unavailable`) over `/health/ready`, and enables automatic zero-restart transition to `200 ready` once `cmd/migrate` completes.
- **Trade-offs**: Operators and orchestrators must gate traffic on `/health/ready` (`200`), not `/health/live` (`200`) or TCP port bind alone.
- **Security**: HTTP surface binds only after config validation succeeds (ADR-019) and only to literal loopback IPs (ADR-010); `/health/ready` returns `503` until `VerifySchema` confirms privileges and ledger integrity.
- **Verification Evidence**: `cmd/flowcore/main.go`, `internal/store/postgres/pool.go`, `TestRunOptionBStartupAndCleanShutdown`, `TestDB006_DB020_CompiledBinaryUnreachableDBStartupAndCleanShutdown`, `TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step`.

---

### ADR-019: Fail-fast configuration validation before network bind

- **Context**: Invalid `FLOWCORE_LISTEN_ADDR`, missing/malformed `FLOWCORE_DATABASE_URL`, or out-of-range pool/timeout values indicate operator misconfiguration that cannot self-heal at runtime.
- **Decision**: Validate `config.ListenAddr()` and `config.LoadDatabaseConfig()` (including `pgxpool.ParseConfig` parameter verification) synchronously at the start of `cmd/flowcore`'s `run()` before constructing `Store` or binding any TCP listener; exit non-zero immediately on failure.
- **Alternatives**:
  1. Defer URL/pool validation until first database call.
  2. Silently clamp out-of-range environment values to defaults.
- **Rationale**: Silent clamping hides operator typos (e.g., `FLOWCORE_DB_HEALTH_TIMEOUT=30s` > `FLOWCORE_DB_QUERY_TIMEOUT=5s`); failing fast before `net.Listen` ensures misconfigured instances never report alive on HTTP.
- **Trade-offs**: Requires `FLOWCORE_DATABASE_URL` to be set even if running `cmd/flowcore` just to inspect `/health/live` (unit handler `api.Handler()` still exists for nil-checker tests).
- **Security**: `validateDatabaseURL` avoids returning `*pgconn.ParseConfigError` so malformed URLs containing passwords or tokens never echo credentials to stderr/logs.
- **Verification Evidence**: `internal/config/db.go`, `cmd/flowcore/main.go`, `TestRunFailsFastOnInvalidConfigAndRedactsSecrets`, `TestDB005_CompiledBinaryFailsFastOnInvalidConfigWithoutLeakingSecrets`.

---

### ADR-020: No auto-migration inside the server process

- **Context**: Some services run SQL migrations automatically during API server startup. FlowCore separates runtime serving (`cmd/flowcore`) from DDL execution (`cmd/migrate`).
- **Decision**: `cmd/flowcore` and `internal/store/postgres` **never** execute `CREATE SCHEMA`, `CREATE TABLE`, or `migrations.Apply`. `Store.VerifySchema` performs strictly read-only verification and returns `schema_missing` or `schema_incompatible` if DDL has not been applied out-of-band.
- **Alternatives**:
  1. Auto-run `migrations.Apply` in `cmd/flowcore` on boot.
- **Rationale**: Auto-migration in `cmd/flowcore` would require the runtime service role to hold DDL/owner privileges, introduce startup lock contention across multi-instance deployments, and require `psql` inside the runtime container image. Keeping migrations in `cmd/migrate` preserves least-privilege separation and deterministic deployment gates.
- **Trade-offs**: Operators must run `cmd/migrate` explicitly before `/health/ready` becomes `200 ready`.
- **Security**: Enforces privilege separation between migration-owner role and runtime DML role (`SELECT, INSERT, UPDATE` only).
- **Verification Evidence**: `internal/store/postgres/schema.go`, `TestDB022_MigrationsApplyAndStoreVerifySchemaConsistency` (verifies `to_regnamespace('flowcore') IS NULL` remains true after `VerifySchema` fails on empty DB).

---

### ADR-021: Runtime schema and SHA-256 ledger verification reusing `migrations.Expected()`

- **Context**: Simply checking `SELECT 1` or `to_regclass('flowcore.jobs')` cannot detect unapplied migrations, partial schemas, tampered SQL, or version skew between the running `flowcore` binary and the PostgreSQL database.
- **Decision**: Export `migrations.Expected() ([]ExpectedMigration, error)` from `migrations/migrate.go` (reusing the embedded `*.sql` loader and SHA-256 checksum computation) and verify `flowcore` schema, all 4 tables, and the full `flowcore.schema_migrations` ledger (`version`, `name`, `checksum`) in `Store.VerifySchema`.
- **Alternatives**:
  1. Duplicate expected migration versions/checksums inside `internal/store/postgres`.
  2. Check only `SELECT max(version) FROM flowcore.schema_migrations`.
- **Rationale**: Single-source-of-truth metadata via `migrations.Expected()` eliminates drift between `cmd/migrate` and `cmd/flowcore` while catching empty ledgers (`schema_missing`) as well as partial, future, renamed, or checksum-mutated migrations (`schema_incompatible`).
- **Trade-offs**: `VerifySchema` executes 4 lightweight catalog/ledger queries per uncoalesced readiness probe (~`0.894 ms/op` total including `Ping` on local PG 18.6); negligible for readiness checks, and coalesced under concurrency.
- **Security**: Prevents a stale or newer binary from silently corrupting state against an incompatible schema.
- **Verification Evidence**: `migrations/migrate.go` (`TestExpected`), `internal/store/postgres/schema.go` (`TestValidateLedger`, `TestVerifySchemaWithQuerier`), `TestDB008_MissingSchemaAndEmptyLedger`, `TestDB009_SchemaIncompatibleLedgerMutations`, `TestDB022_MigrationsApplyAndStoreVerifySchemaConsistency`.

---

### ADR-022: Runtime least-privilege permission checks via catalog functions

- **Context**: A runtime role with `CONNECT` on the database can pass `SELECT 1` (`Ping`) and even see `pg_namespace` entries yet fail at job submission or task execution with SQLSTATE `42501` (`permission denied`) if schema `USAGE` or table `SELECT/INSERT/UPDATE` grants are missing.
- **Decision**: `Store.VerifySchema` explicitly checks `has_schema_privilege(current_user, 'flowcore', 'USAGE')`, `has_table_privilege(current_user, 'flowcore.schema_migrations', 'SELECT')`, and `has_table_privilege(current_user, 'flowcore.{jobs,tasks,task_attempts}', 'SELECT, INSERT, UPDATE')`, classifying any false result or `42501` error as `database_permission_denied`.
- **Alternatives**:
  1. Defer permission failures until Phase 03 job/task write queries fail at runtime.
  2. Grant superuser/owner privileges to the runtime role.
- **Rationale**: Surfacing missing grants immediately on `/health/ready` (`503 database_permission_denied`) catches misconfigured IAM/PostgreSQL roles before traffic is routed, while enabling minimal-privilege runtime accounts (no `CREATE`, `DROP`, `TRUNCATE`, or `DELETE` required in Phase 02).
- **Trade-offs**: Assumes `current_user` directly holds or inherits the checked privileges via role membership (handled natively by PostgreSQL's `has_*_privilege`).
- **Security**: Directly validates least-privilege separation in both unit and integration tests.
- **Verification Evidence**: `internal/store/postgres/schema.go`, `TestVerifySchemaWithQuerier`, `TestDB017_RestrictedRuntimeRolePermissionDenied`, `TestDB017_HTTPHealthReadyPermissionDeniedOnRestrictedRole`.

---

### ADR-023: Separate `/health/live` vs `/health/ready` with single-flight probe coalescing

- **Context**: Conflating process liveness with database readiness causes orchestrators to kill and restart healthy server processes during transient database outages; conversely, uncoalesced `/health/ready` polling under load can stampede the connection pool.
- **Decision**:
  - `GET /health/live` returns `200 {"status":"alive"}` without touching PostgreSQL.
  - `GET /health/ready` invokes `Store.CheckReadiness(r.Context())`, which coalesces concurrent callers onto a single `inFlightReadiness` goroutine bounded by `WithHealthTimeout(context.Background())`, while sequential calls always execute a fresh probe (no stale TTL cache). Both responses set `Cache-Control: no-store`.
- **Alternatives**:
  1. TTL-cached readiness result (e.g., 5s cache).
  2. Uncoalesced per-request `Ping` + `VerifySchema`.
- **Rationale**: Single-flight without TTL caching prevents pool exhaustion under concurrent probes (50 concurrent requests with `MaxConns=5` never exceed 5 PG sessions) while ensuring immediate accuracy on sequential state transitions (e.g., right after `cmd/migrate` or outage). Running the shared probe on `WithHealthTimeout(context.Background())` prevents one caller's canceled request from aborting the probe for other concurrent callers.
- **Trade-offs**: High-frequency sequential polling hits PostgreSQL on each sequential probe (`0.894 ms/op` store, `1.949 ms` p50 HTTP); acceptable for standard health probe intervals (`5s–30s`).
- **Security**: Prevents readiness probe storms from becoming a self-inflicted DoS on PostgreSQL connections.
- **Verification Evidence**: `internal/store/postgres/health.go`, `internal/api/health.go`, `TestCheckReadinessSingleFlightCoalescing`, `TestCheckReadinessSequentialCallsNeverUseStaleCache`, `TestCheckReadinessCallerCancelDoesNotAbortSharedProbe`, `TestDB023_HTTPConcurrentHealthReadyBoundedConnections`.

---

### ADR-024: SQLSTATE classification and credential/error sanitization

- **Context**: Raw `pgx`/`pgconn` errors (`*pgconn.ConnectError`, `*pgconn.ParseConfigError`, `*pgconn.PgError`) can embed raw DSN credentials, query parameters, table names, or SQL fragments. Exposing them in logs or HTTP 503 responses leaks secrets and internal schema details.
- **Decision**:
  - Centralize error classification in `internal/store/postgres/errors.go` (`ClassifyError`, `ReasonOf`, `SQLState`, `IsRetryable`), mapping PostgreSQL SQLSTATE codes, `puddle.ErrClosedPool`, `context` errors, and transport errors into 6 fixed readiness reasons + `IsRetryable` flags.
  - Strip `*pgconn.ConnectError` and `*pgconn.ParseConfigError` via `stripSensitiveDriverWrappers`.
  - Redact DSN credentials in `config.RedactDatabaseURL` and `DatabaseConfig.LogValue()` / `String()`, and restrict `/health/ready` JSON and `readinessTracker` transition logs to sanitized enum reasons and SQLSTATE codes only.
- **Alternatives**:
  1. Return `err.Error()` directly in `/health/ready` or structured logs.
  2. Regex-scrub URLs after error formatting.
- **Rationale**: Structural wrapper stripping and fixed-enum reason whitelisting guarantee zero credential or raw SQL leakage by construction, avoiding brittle regex scrubbing gaps. Transition-only logging in `readinessTracker` also prevents log flooding when `/health/ready` is polled continuously while unhealthy.
- **Trade-offs**: Operators diagnosing uncommon unclassified errors see `database_unavailable` in HTTP responses and SQLSTATE (when present) in transition logs rather than raw PG error text.
- **Security**: Tested explicitly with synthetic passwords, usernames, query tokens (`sslpassword`, `token`), and SQL fragments across config, store, HTTP, and compiled binary tests.
- **Verification Evidence**: `internal/config/db.go`, `internal/store/postgres/errors.go`, `internal/api/health.go`, `TestDatabaseConfigCredentialRedaction`, `TestClassifyErrorRedactsDriverCredentials`, `TestHealthReadyNoCredentialOrRawErrorLeakage`, `TestHealthReadyLogsTransitionsWithoutFlooding`, `TestDB003`, `TestDB004`, `TestDB005`, `TestDB018`.

---

### ADR-025: Ordered shutdown gating before `store.Close()`

- **Context**: Closing `*pgxpool.Pool` immediately on `SIGINT`/`SIGTERM` while HTTP requests are still draining causes in-flight handlers to fail with closed-pool errors; conversely, leaving the pool open without gating lets load balancers see `200 ready` until sockets die.
- **Decision**: Execute shutdown in strict order inside `cmd/flowcore`:
  1. `store.MarkShuttingDown()` (flips `/health/ready` immediately to `503 shutting_down` while `/health/live` stays `200 alive`).
  2. `srv.Shutdown(shutdownCtx)` bounded by `defaultShutdownTimeout` (`5s`, falling back to `srv.Close()` on timeout).
  3. Wait for `srv.Serve` completion.
  4. `store.Close()` (idempotent pool close, guaranteed even on forced shutdown timeout or early `Serve` error).
- **Alternatives**:
  1. `defer store.Close()` only without `MarkShuttingDown()` gating.
  2. Wait an arbitrary `time.Sleep` before `srv.Shutdown`.
- **Rationale**: Deterministic ordering eliminates race conditions between draining requests and pool teardown, works identically on Unix (`SIGINT`/`SIGTERM`) and Windows (`CTRL_BREAK_EVENT`/`os.Interrupt`), and guarantees `0` leaked PostgreSQL sessions (`pg_stat_activity`).
- **Trade-offs**: Requires `srv.Shutdown` timeout (`5s`) to be bounded so hung HTTP clients cannot block process exit indefinitely.
- **Security**: Ensures clean session termination without orphaned database locks or dangling connections.
- **Verification Evidence**: `cmd/flowcore/main.go`, `internal/store/postgres/health.go`, `TestRunShutdownGatingAndDrainOrdering`, `TestRunShutdownTimeoutForcesCloseAndClosesStore`, `TestDB019_HTTPShutdownFlipsReadyWhileLiveStays200`, `TestDB006_DB020_CompiledBinaryUnreachableDBStartupAndCleanShutdown`, `TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step`.

---

### ADR-026: Strict non-skipping CI PostgreSQL integration and recovery verification

- **Context**: Integration test suites that silently `t.Skip()` when environment variables or PostgreSQL are absent create false confidence ("green CI" that never ran database tests).
- **Decision**:
  - Require `FLOWCORE_INTEGRATION_TEST=1` and valid DB env vars inside `migrations`, `internal/store/postgres`, `internal/api`, and `cmd/flowcore` integration tests (`t.Fatal` if missing — never `t.Skip`).
  - Run `go test -tags=integration -run='^$' ./...` in the `verify` job (`ubuntu-latest` and `windows-latest`) so integration test code always compiles on every OS.
  - Run `scripts/phase02-ci-integration.sh` in the `PostgreSQL integration` job (`ubuntu-latest`), failing explicitly if any package reports `[no test files]`, `no tests to run`, `--- SKIP:`, or zero `--- PASS:` lines, and executing a full live `cmd/flowcore` + `cmd/migrate` outage/restart recovery check against an isolated `postgres:18.7` Compose instance.
- **Alternatives**:
  1. `t.Skip("postgres not configured")` in integration tests.
  2. Mocked-only database tests in CI.
- **Rationale**: Real PostgreSQL behavior (SQLSTATEs, `pg_stat_activity` bounds, `has_table_privilege`, real socket teardown, and binary signal shutdown) cannot be faithfully verified with mocks.
- **Trade-offs**: Requires Docker/Compose or local PostgreSQL 18 when running `-tags=integration` locally; standard `go test ./...` remains fast and dependency-free for unit tests.
- **Security**: CI uses isolated ephemeral `COMPOSE_PROJECT_NAME` and synthetic CI-only credentials (`flowcore_ci_synthetic_only`), never touching developer volumes.
- **Verification Evidence**: `.github/workflows/ci.yml`, `scripts/phase02-ci-integration.sh`, `internal/store/postgres/integration_test.go`, `internal/api/integration_test.go`, `cmd/flowcore/acceptance_test.go`.

---

## Phase 03 decisions (`feat/durable-job-management`)

| ADR | Decision | Status |
|---|---|---|
| 027 | Monotonic RFC 9562 UUIDv7 IDs for jobs and tasks | Accepted |
| 028 | Canonical JSON normalization and length-prefixed SHA-256 request fingerprint | Accepted |
| 029 | Concurrency-safe idempotency via `ON CONFLICT (idempotency_key) DO NOTHING` in `READ COMMITTED` | Accepted |
| 030 | Single-statement `unnest` batch task insertion | Accepted |
| 031 | Explicit 5-status `UNION ALL Merge Append` keyset pagination over `tasks_job_status_idx` | Accepted |
| 032 | Explicit job status derivation including `partially_failed` and terminal progress percentage | Accepted |
| 033 | Structured JSON error envelope (`APIErrorResponse`) and bounded `LimitsConfig` | Accepted |
| 034 | Omission of `payload` and `lease_token` from `GET /v1/jobs/{id}/tasks` | Accepted |

---

### ADR-027: Monotonic RFC 9562 UUIDv7 IDs for jobs and tasks

- **Context**: `flowcore.jobs.id` and `flowcore.tasks.id` are `uuid PRIMARY KEY` columns. Random UUIDv4 primary keys fragment B-tree pages under multi-thousand-row batch inserts and cannot provide deterministic creation-ordered keyset pagination without secondary timestamp tie-breakers.
- **Decision**: Implement `domain.NewUUIDv7()` and `domain.NewBatchUUIDv7(count)` in `internal/domain/uuid.go` following RFC 9562 (`48-bit unix_ts_ms | 4-bit version 7 | 12-bit monotonic rand_a | 2-bit variant 10 | 62-bit crypto/rand rand_b`), while keeping `domain.NewUUIDv4()` for HTTP `X-Request-Id` generation.
- **Alternatives**:
  1. Rely on PostgreSQL `DEFAULT gen_random_uuid()` (UUIDv4) server-side.
  2. External UUID libraries (`google/uuid`, `oklog/ulid`).
- **Rationale**: Generating monotonic UUIDv7 batches in Go assigns deterministic strictly ascending `id` values (`ids[i] < ids[i+1]`) across up to `10,000` tasks per job before the transaction runs, avoids `RETURNING` round-trips for task IDs, yields sequential index locality on `tasks_pkey` and `tasks_job_status_idx`, and avoids third-party dependencies. Entropy reads (`rand.Reader`) occur outside `uuidV7Mu` so concurrent submissions do not serialize on CSPRNG syscalls.
- **Trade-offs**: Clock monotonicity relies on logical `lastTs`/`lastRandA` advancement when >4,096 UUIDs are minted in one millisecond or if wall-clock time steps backward; across independent API server processes, cross-node ordering is millisecond-approximate rather than globally serialized (acceptable since task ordering is per-job).
- **Security**: `rand_b` uses `crypto/rand` (`62` bits per UUID); request correlation IDs (`X-Request-Id`) use random UUIDv4 (`NewUUIDv4`) so request IDs do not leak server timestamp counters.
- **Verification Evidence**: `internal/domain/uuid.go`, `internal/domain/domain_test.go` (`TestUUIDParsingFormattingAndJSON`, `TestNewUUIDv4AndMonotonicUUIDv7`), `TestPhase03_ListJobTasksPaginationAndStatusFilter`.

---

### ADR-028: Canonical JSON normalization and length-prefixed SHA-256 request fingerprint

- **Context**: Retried `POST /v1/jobs` requests from SDKs or HTTP clients may reorder JSON object keys, alter whitespace, pass `Idempotency-Key` in header vs body, or omit defaulted fields (`payload`, `max_attempts`). Without normalization, equivalent retries would trigger false `409 Conflict` errors; conversely, storing raw JSON bytes risks exceeding PostgreSQL `CHECK (octet_length(payload::text) <= 65536)` due to PostgreSQL's `jsonb::text` formatting spacing.
- **Decision**:
  - Implement `domain.CanonicalizeJSON` (`internal/domain/fingerprint.go`) to normalize empty/whitespace payloads to `{}`, reject invalid UTF-8, embedded NUL bytes / `\u0000` (which PostgreSQL `jsonb` rejects), and trailing tokens, preserve `json.Number`, sort object keys lexicographically, and disable HTML escaping.
  - Implement `domain.EstimatePGJSONBTextBytes` to match PostgreSQL `jsonb::text` spacing (`+1` byte per structural `,` and `:`) and reject oversized payloads before database execution.
  - Implement `domain.ComputeRequestFingerprint` as a length-prefixed SHA-256 digest over `"flowcore:job-submission:v1"`, trimmed `idempotency_key`, task count, and each normalized task's `(type, max_attempts, canonical_payload)`.
- **Alternatives**:
  1. Hash raw HTTP request bytes directly.
  2. Store canonicalized JSON text in `flowcore.jobs` and compare text equality on replay.
- **Rationale**: Length-prefixed binary framing prevents concatenation ambiguity (`"ab"+"c"` vs `"a"+"bc"`), stores a fixed 32-byte `request_hash` (`CHECK (octet_length(request_hash) = 32)`), and decouples idempotency equivalence from JSON formatting or defaulted field omission.
- **Trade-offs**: Numeric literal formatting differences (e.g., `1` vs `1.0`) are preserved via `dec.UseNumber()` rather than coerced to `float64`, avoiding precision loss on 64-bit integers.
- **Security**: Prevents NUL-byte JSONB injection errors and ensures errors from `CanonicalizeJSON` never echo raw payload contents.
- **Verification Evidence**: `internal/domain/fingerprint.go`, `internal/domain/domain_test.go` (`TestCanonicalizeJSON`, `TestEstimatePGJSONBTextBytes`, `TestRequestFingerprintDeterminismAndSensitivity`), `TestPhase03_IdempotencyNormalizationAndConflict`, `TestPhase03_HTTPInputAndLimitBoundaries`.

---

### ADR-029: Concurrency-safe idempotency via `ON CONFLICT (idempotency_key) DO NOTHING` in `READ COMMITTED`

- **Context**: Concurrent duplicate `POST /v1/jobs` requests with the same `idempotency_key` can arrive simultaneously across HTTP handlers. Naive `SELECT`-then-`INSERT` races under `READ COMMITTED` cause unique violation `23505` errors for concurrent losers, while `SERIALIZABLE` retries add complexity and abort storms under contention.
- **Decision**: Execute `Store.CreateJob` in `pgx.ReadCommitted` using `INSERT INTO flowcore.jobs ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, created_at` (`insertJobSQL`). If `RETURNING` returns `pgx.ErrNoRows`, query `selectJobByIdempotencyKeySQL`, compare `request_hash`, and either return `ErrIdempotencyConflict` (`409`) or load `selectTaskCountsByJobSQL`, roll back the read-only tx, and return `AcceptedJob{Deduplicated: true}` (`200`), with one bounded retry (`errRetryConcurrentIdempotency`) if a concurrent winner rolled back before committing.
- **Alternatives**:
  1. `INSERT` without `ON CONFLICT` followed by catching SQLSTATE `23505` (aborts the entire Postgres transaction and requires a second transaction).
  2. `SERIALIZABLE` isolation for all job submissions.
  3. Advisory locks per `idempotency_key`.
- **Rationale**: Under PostgreSQL `READ COMMITTED`, `ON CONFLICT DO NOTHING` natively blocks concurrent contenders until the first writer commits or rolls back. Once unblocked with `ErrNoRows`, the committed job row and all its `unnest`-inserted tasks are immediately visible to the next `SELECT` inside the same transaction without aborting or requiring `23505` exception handling.
- **Trade-offs**: Contending duplicates on the *same* `idempotency_key` serialize behind the winning transaction's commit; independent `idempotency_key` submissions proceed fully in parallel (`20_independent_concurrent` and `create_job_100_tasks_concurrent_8`).
- **Security**: Guarantees at most one job row and one task batch per `idempotency_key` under arbitrary concurrency (`16_identical_concurrent`, `16_conflicting_concurrent`, 10-way HTTP burst).
- **Verification Evidence**: `internal/store/postgres/jobs.go`, `TestPhase03_ConcurrencyIdenticalConflictingAndIndependent`, `TestPhase03_HTTPConcurrencyBursts`, `TestPhase03_CompiledBinary22StepAcceptance` (Steps 14–15).

---

### ADR-030: Single-statement `unnest` batch task insertion

- **Context**: A single job can contain up to `5,000` default (`10,000` max configurable) tasks. Inserting tasks row-by-row or via `pgx.Batch` with `N` `INSERT` statements incurs `N` statement executions and trigger/round-trip overhead.
- **Decision**: Persist all tasks for a job in a single SQL statement using `unnest($1::uuid[], $3::text[], $4::text[], $5::int4[])` (`batchInsertTasksSQL`) inside the same transaction as `insertJobSQL`.
- **Alternatives**:
  1. Loop of `N` `tx.Exec` calls or `pgx.Batch`.
  2. `pgx.CopyFrom` (PostgreSQL `COPY` protocol).
- **Rationale**: Single-statement `unnest` executes in one network round-trip, invokes `flowcore.tasks` schema `DEFAULT` and `CHECK` constraints directly (including `payload::jsonb` cast and `tasks_job_id_fkey`), rolls back atomically on any row failure (`23505`, `23514`, `22P02`), and achieves `11,248 tasks/s` (`88.91 ms/op` for 1,000 tasks) and `14,568 tasks/s` (`343.79 ms/op` for 5,000 tasks) in store benchmarks.
- **Trade-offs**: Binds 4 parallel typed arrays (`[]pgtype.UUID`, `[]string`, `[]string`, `[]int32`) per job submission (`buildTaskBatchArrays`).
- **Security**: Fully parameterized (`$1..$5`); malformed JSON payloads (`22P02`) or constraint failures (`23514`) are caught by `classifyCreateJobError` and mapped to sanitized `domain.ErrValidation` without echoing payload text.
- **Verification Evidence**: `internal/store/postgres/jobs.go`, `TestPhase03_CreateJobAtomic100And1000Tasks`, `TestPhase03_CreateJobRollbackOnTaskBatchConstraintFailure`, `TestPhase03_ExplainAnalyzeQueryPlans` (`CreateJob_unnest_1000`), `BenchmarkPhase03StorePersistence`.

---

### ADR-031: Explicit 5-status `UNION ALL Merge Append` keyset pagination over `tasks_job_status_idx`

- **Context**: `migrations/0001_execution.sql` indexes `flowcore.tasks(job_id, status, id)` (`tasks_job_status_idx`) and `PRIMARY KEY (id)` (`tasks_pkey`), with no `(job_id, id)` index. Because Phase 03 assigns monotonic UUIDv7 IDs, tasks from different jobs occupy interleaved/contiguous ranges in `tasks_pkey`. During Phase 03 benchmarking, a unified `WHERE job_id = $1 AND ($2::text IS NULL OR status = $2) ORDER BY id ASC LIMIT $4` query caused PostgreSQL to scan `tasks_pkey` across other jobs (`180.5 ms/op`).
- **Decision**: Split `ListJobTasks` into 4 explicit SQL queries without adding a `0002` schema migration:
  - Filtered (`status != nil`): `listJobTasksFilteredNoCursorSQL` / `listJobTasksFilteredCursorSQL` targeting `tasks_job_status_idx(job_id, status, id)`.
  - Unfiltered (`status == nil`): `listJobTasksUnfilteredNoCursorSQL` / `listJobTasksUnfilteredCursorSQL` combining 5 `UNION ALL` branches (one per task state: `queued`, `running`, `retry_wait`, `succeeded`, `failed`), each ordered by `id ASC LIMIT $fetchLimit`, wrapped in an outer `ORDER BY id ASC LIMIT $fetchLimit`.
- **Alternatives**:
  1. Add a `0002_tasks_job_id_idx.sql` migration indexing `flowcore.tasks(job_id, id)`.
  2. Use `OFFSET`/`LIMIT` pagination.
- **Rationale**: Keyset pagination (`id > cursor`) avoids `OFFSET` scan degradation, and the 5-branch `UNION ALL` guarantees PostgreSQL uses `Merge Append` over `tasks_job_status_idx` with zero schema changes to Phase 01's `0001_execution.sql`. This reduced `list_job_tasks_page200_of_1000` from `180.5 ms/op` (`p50=136.4 ms`) to `1.596 ms/op` (`p50=1.038 ms`) — a **113x** throughput gain and **131x** p50 drop (`1.071 ms` on a 50-job / 50,000-row table).
- **Trade-offs**: Assumes the `flowcore.tasks.status` enum stays fixed to the 5 states checked in `0001_execution.sql`. If future migrations add task states, either a new branch or a dedicated `(job_id, id)` index must be added.
- **Security**: Eliminates `O(total_table_rows)` query amplification on multi-job tables and omits `payload` / `lease_token` from projections.
- **Verification Evidence**: `internal/store/postgres/jobs.go`, `TestPhase03_ListJobTasksPaginationAndStatusFilter`, `TestPhase03_ExplainAnalyzeQueryPlans` (`ListJobTasks_unfiltered_page1`, `ListJobTasks_unfiltered_page2_cursor`, `ListJobTasks_filtered_queued_cursor`), `BenchmarkPhase03StorePersistence`, [defects](DEFECTS.md) (`P3-001`).

---

### ADR-032: Explicit job status derivation including `partially_failed` and terminal progress percentage

- **Context**: `flowcore.jobs` intentionally stores no mutable `status` column (`migrations/0001_execution.sql`), per ADR-007 ("Derive progress from task states"). A formal, unambiguous status state machine and completion percentage formula are needed across domain logic, `CreateJob` deduplication, and `GET /v1/jobs/{id}`.
- **Decision**: Implement `domain.DeriveJobStatus(c TaskCounts)` and `domain.ComputeProgressPercent(c TaskCounts)` (`internal/domain/job.go`):
  - `queued`: `Total <= 0 || Queued == Total`.
  - `running`: any non-terminal task remains (`Queued + Running + RetryWait > 0`) and at least one task has progressed beyond `queued` (`Running > 0 || RetryWait > 0 || Succeeded > 0 || Failed > 0`).
  - `succeeded`: all tasks terminal and `Failed == 0`.
  - `failed`: all tasks terminal and `Succeeded == 0`.
  - `partially_failed`: all tasks terminal with both `Succeeded > 0` and `Failed > 0`.
  - `progress_percent`: `math.Round((Succeeded + Failed) * 10000.0 / Total) / 100.0`, clamped to `[0, 100]`.
- **Alternatives**:
  1. Treat `running` + `failed > 0` as `partially_failed` before all tasks reach terminal states.
  2. Maintain a denormalized `flowcore.jobs.status` column updated by triggers or workers.
- **Rationale**: Keeping `status` `running` until all tasks terminate guarantees `progress_percent == 100` whenever a job enters a terminal state (`succeeded`, `failed`, or `partially_failed`), avoids write-hot lock contention on `flowcore.jobs`, and derives counts from a single `selectJobProgressSQL` snapshot (`GROUP BY j.id`).
- **Trade-offs**: `GET /v1/jobs/{id}` aggregates `flowcore.tasks` rows for the job (`2.680 ms` execution for 1,000 tasks on PG 18.6); acceptable for job inspection intervals.
- **Security**: `ValidateTaskCounts` provides explicit overflow-safe invariant checking (`sum == Total`).
- **Verification Evidence**: `internal/domain/job.go`, `internal/domain/domain_test.go` (`TestDeriveJobStatusAndProgress`), `TestPhase03_GetJobProgressMixedStatesAndConstraints`, `TestGetJobProgressAndMixedStates`.

---

### ADR-033: Structured JSON error envelope (`APIErrorResponse`) and bounded `LimitsConfig`

- **Context**: Phase 03 introduces client-supplied JSON payloads, query parameters, and bounded resource limits (`MaxRequestBodyBytes`, `MaxTasksPerJob`, `MaxTaskPayloadBytes`, `MaxIdempotencyKeyBytes`, `MaxTaskTypeBytes`, `DefaultPageLimit`, `MaxPageLimit`). Error responses must distinguish client validation (`400`), oversized bodies (`413`), media types (`415`), conflicts (`409`), missing jobs (`404`), and database outages (`503`) without leaking raw payloads, SQL, or DSN secrets.
- **Decision**:
  - Define `config.LimitsConfig` (`internal/config/limits.go`) with defaults (`16 MiB`, `5000`, `65536`, `256`, `128`, `100`, `200`) and hard upper/lower bounds (`MaxAllowedTaskPayloadBytes=65536`, `MaxAllowedIdempotencyKeyBytes=256`, `MaxAllowedTaskTypeBytes=128` matching `0001_execution.sql` `CHECK` constraints) validated fail-fast at startup.
  - Define `APIErrorResponse` (`{"error":{"code","message","request_id","details"}}`) in `internal/api/errors.go` and sanitize all validation, JSON decode, and store/SQLSTATE failures before serialization.
- **Alternatives**:
  1. Return `err.Error()` directly from `json.Decoder` or `pgx` in HTTP responses.
  2. Hardcode resource limits without environment configurability.
- **Rationale**: Bounded `LimitsConfig` lets operators tune limits strictly downward or within schema-safe ceilings while preventing OOM/DoS attacks (`MaxBytesReader`), and fixed error classification ensures zero secret or payload reflection.
- **Trade-offs**: `json.Decoder` errors map to uniform `invalid_json` messages rather than Go struct/field type internals.
- **Security**: Tested against credentialed DSNs, secret task payloads, NUL bytes, ASCII control chars, unknown JSON fields, trailing tokens, and oversized payloads.
- **Verification Evidence**: `internal/config/limits.go`, `internal/config/limits_test.go`, `internal/api/errors.go`, `internal/api/jobs.go`, `internal/api/jobs_test.go`, `TestPhase03_HTTPInputAndLimitBoundaries`, `TestPhase03_HTTPDatabaseOutageReturns503WithZeroRowsAndNoSecretLeakage`.

---

### ADR-034: Omission of `payload` and `lease_token` from `GET /v1/jobs/{id}/tasks`

- **Context**: Task payloads can be up to `64 KiB` per task and may contain sensitive application parameters; `lease_token` is a fencing capability used by future Phase 04+ workers to authorize state mutations.
- **Decision**: `domain.TaskSummary` (`internal/domain/job.go`) and `ListJobTasks` (`internal/store/postgres/jobs.go`) omit both `payload` and `lease_token` from SQL `SELECT` lists and JSON responses.
- **Alternatives**:
  1. Return full `flowcore.tasks` rows including `payload` and `lease_token` in task list responses.
- **Rationale**: Excluding `payload` keeps paginated `200`-task responses compact (`~36 KB` vs up to `12.8 MB`) and avoids exposing sensitive payload data in list views/logs; excluding `lease_token` prevents read-only API observers from forging Phase 04+ worker heartbeat/complete/fail fencing tokens.
- **Trade-offs**: Callers inspecting task payloads must retain them in application storage (per ADR-009) or await a dedicated explicit task-detail contract if ever needed.
- **Security**: Explicitly asserted in both unit (`TestListJobTasksPaginationAndSecurity`) and live HTTP integration tests (`TestPhase03_HTTPJobsLifecyclePaginationAndIdempotency`).
- **Verification Evidence**: `internal/domain/job.go`, `internal/store/postgres/jobs.go`, `TestListJobTasksPaginationAndSecurity`, `TestPhase03_HTTPJobsLifecyclePaginationAndIdempotency`.

---

## Phase 04 decisions (`docs/phases/PHASE_04.md`)

### ADR-035: HTTP-only workers authenticated by a shared worker token

- **Context**: Phase 04 adds worker processes that claim, heartbeat, complete and fail tasks. Workers must run as separate processes (ADR-005) without new infrastructure, and the prototype is still loopback-only (ADR-010).
- **Decision**: Workers talk to `cmd/flowcore` only over the REST API (`/v1/workers/claim`, `/v1/tasks/{id}/heartbeat|complete|fail`, `GET /v1/tasks/{id}/attempts`). These endpoints require `Authorization: Bearer <FLOWCORE_WORKER_TOKEN>`: at least 32 bytes, no whitespace or control characters, compared in constant time, never logged, and checked before any database access (`401 unauthorized`). Without a token the worker endpoints are disabled. Job submission and the Phase 03 read endpoints keep their Phase 03 behaviour.
- **Alternatives**: (1) Workers connect to PostgreSQL directly: fewer hops, but every worker holds database credentials and the fencing rules live in every client. (2) Per-worker credentials or mTLS: stronger identity, but needs key distribution that M01 does not require.
- **Rationale**: One place enforces fencing and state transitions; workers need no database access; a shared secret is enough to keep stray local processes from acknowledging tasks on a loopback-only server.
- **Trade-offs**: All workers share one secret, and `worker_id` is informational, not an identity. Revisit with multi-tenant auth before any non-loopback deployment.
- **Verification Evidence**: P1: `internal/config/execution.go`, `internal/config/execution_test.go` (`TestLoadExecutionConfigRejects`, `TestExecutionConfigNeverLogsToken`). Endpoint checks land in P3.
