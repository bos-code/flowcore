# Decision register

## Phase 00 & Phase 01 baseline decisions

| ADR | Decision | Status |
|---|---|---|
| 001 | Go core, single module | Established |
| 002 | PostgreSQL as durable source of truth | Established (schema, migrations, and pool connectivity implemented; execution queries in Phase 03) |
| 003 | At-least-once execution, idempotent external effects | Established |
| 004 | REST JSON first | Proposed (health surface implemented; `/v1/*` job/worker endpoints in Phase 03) |
| 005 | Independent workers | Proposed |
| 006 | Transactional claims using SKIP LOCKED | Proposed |
| 007 | Derive progress from task states | Proposed |
| 008 | Database-authoritative lease clock and fencing | Proposed |
| 009 | Large inputs owned by application | Established |
| 010 | Loopback-only unauthenticated prototype | Established |
| 011 | Apache-2.0 recommended; owner decision pending | Open |
| 012 | Product differentiation | Open |
| 013 | Distributed deployment | Deferred |
| 014 | Retry/timeout defaults | Experimental |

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
