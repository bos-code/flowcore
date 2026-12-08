# Persistence and Database Connectivity

## Driver and connection pool (`pgx/v5` + `pgxpool`)

Phase 02 adds `github.com/jackc/pgx/v5` (`v5.13.0`) and `github.com/jackc/puddle/v2` (`v2.2.3`) to `go.mod`. Runtime database connectivity is encapsulated in `internal/store/postgres` (`Store`), which owns a single bounded `*pgxpool.Pool` with `RuntimeParams["application_name"] = "flowcore"`.

### Pool construction vs live connectivity (Option B startup)

`postgres.New(ctx, cfg)` validates `cfg` and constructs `*pgxpool.Pool` via `pgxpool.NewWithConfig`, but **does not block startup on initial database reachability**. Even when `MinConns > 0` or PostgreSQL is temporarily down/unmigrated at server boot, `postgres.New` succeeds immediately and `cmd/flowcore` binds its loopback HTTP server. Live connectivity and schema readiness are proven only when `Store.Ping` and `Store.VerifySchema` (combined in `Store.CheckReadiness`) succeed.

### Environment variables, defaults, and bounds (`internal/config/db.go`)

All 9 database environment variables are parsed fail-fast by `config.LoadDatabaseConfig()` / `LoadDatabaseConfigFrom()` and validated by `DatabaseConfig.Validate()`:

| Variable | Default | Allowed bounds / invariants | Rationale |
|---|---|---|---|
| `FLOWCORE_DATABASE_URL` | *(required)* | `postgres://` or `postgresql://` scheme, non-empty host, optional port `1..65535`, single-segment non-empty DB path, valid `pgxpool.ParseConfig` params, no leading/trailing whitespace | Explicit, parseable DSN without fragile keyword-DSN ambiguity; validated early with credentials redacted |
| `FLOWCORE_DB_MAX_CONNS` | `10` | `1..256` (`MaxDBConns`) | Caps per-process PostgreSQL sessions (`pg_stat_activity`) to prevent connection exhaustion |
| `FLOWCORE_DB_MIN_CONNS` | `0` | `0..FLOWCORE_DB_MAX_CONNS` | Default `0` avoids holding idle sessions on quiet dev/edge nodes while allowing warm pools where needed |
| `FLOWCORE_DB_CONNECT_TIMEOUT` | `5s` | `> 0` and `<= 5m` (`MaxDBConnectTimeout`) | Bounds TCP/TLS/startup handshake stalls against unreachable hosts |
| `FLOWCORE_DB_QUERY_TIMEOUT` | `5s` | `> 0` and `<= 5m` (`MaxDBQueryTimeout`) | Bounds normal store operations via `store.WithQueryTimeout(ctx)` |
| `FLOWCORE_DB_HEALTH_TIMEOUT` | `2s` | `> 0`, `<= 1m` (`MaxDBHealthTimeout`), and `<= FLOWCORE_DB_QUERY_TIMEOUT` | Keeps `/health/ready` fast and ensures health probes never outlive normal query deadlines |
| `FLOWCORE_DB_MAX_CONN_LIFETIME` | `30m` | `> 0` and `<= 24h` (`MaxDBMaxConnLifetime`) | Periodic connection recycling for server memory hygiene and credential/DNS rotation |
| `FLOWCORE_DB_MAX_CONN_IDLE_TIME` | `5m` | `> 0` and `<= FLOWCORE_DB_MAX_CONN_LIFETIME` | Releases burst connections when load subsides without exceeding connection lifetime |
| `FLOWCORE_DB_HEALTH_CHECK_PERIOD` | `30s` | `> 0` and `<= 1h` (`MaxDBHealthCheckPeriod`) | Background idle-connection validation interval in `pgxpool` |

`Store.WithQueryTimeout(ctx)` and `Store.WithHealthTimeout(ctx)` always respect any **shorter** caller deadline already on `ctx` and tighten longer or unbounded contexts to the configured ceiling.

## Runtime schema, privilege, and ledger verification (`internal/store/postgres/schema.go`)

**The server process never auto-migrates.** Schema DDL changes are exclusively applied out-of-band by `cmd/migrate` (`migrations.Apply`).

`Store.VerifySchema(ctx)` executes four read-only checks within `store.WithHealthTimeout(ctx)`:

1. **Schema existence**: `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'flowcore')`. Missing -> `schema_missing` (`ErrSchemaMissing`).
2. **Required tables**: `to_regclass` for `flowcore.schema_migrations`, `flowcore.jobs`, `flowcore.tasks`, `flowcore.task_attempts`. Any missing -> `schema_missing` (`ErrSchemaMissing`).
3. **Least-privilege runtime permissions**:
   - `has_schema_privilege(current_user, 'flowcore', 'USAGE')`
   - `has_table_privilege(current_user, 'flowcore.schema_migrations', 'SELECT')`
   - `has_table_privilege(current_user, 'flowcore.jobs', 'SELECT, INSERT, UPDATE')`
   - `has_table_privilege(current_user, 'flowcore.tasks', 'SELECT, INSERT, UPDATE')`
   - `has_table_privilege(current_user, 'flowcore.task_attempts', 'SELECT, INSERT, UPDATE')`
   Any false result or SQLSTATE `42501` -> `database_permission_denied` (`ErrPermissionDenied`).
4. **Ledger and SHA-256 checksum validation**: queries `SELECT version, name, checksum FROM flowcore.schema_migrations ORDER BY version` and compares against `migrations.Expected()` via `validateLedger`:
   - Empty ledger -> `schema_missing` (`ErrSchemaMissing`).
   - Partial/unapplied migrations, extra/future versions, duplicate versions, version mismatch, filename mismatch, or SHA-256 checksum mismatch -> `schema_incompatible` (`ErrSchemaIncompatible`).

## SQLSTATE error classification (`internal/store/postgres/errors.go`)

`ClassifyError(op, err)` strips sensitive driver wrappers (`*pgconn.ConnectError`, `*pgconn.ParseConfigError`) and classifies errors into `*postgres.Error` with `Op`, `Reason`, `Code` (SQLSTATE), and `Retryable`:

| Source / SQLSTATE | `Reason` | Sentinel (`errors.Is`) | `IsRetryable` | Notes |
|---|---|---|---|---|
| `ErrShuttingDown`, `puddle.ErrClosedPool` | `shutting_down` | `ErrShuttingDown` | `false` | Pool closed or shutdown initiated |
| `42501`, `28000`, `28P01` | `database_permission_denied` | `ErrPermissionDenied` | `false` | Insufficient privileges or invalid auth |
| `3F000`, `42P01`, `42703` | `schema_missing` | `ErrSchemaMissing` | `false` | Missing schema, table, or column |
| `ErrSchemaIncompatible` | `schema_incompatible` | `ErrSchemaIncompatible` | `false` | Migration ledger version/name/checksum drift |
| `57014`, `context.DeadlineExceeded`, `pgconn.Timeout`, `net.Error.Timeout()` | `database_timeout` | `ErrDatabaseTimeout` | `false` | Statement canceled / query or dial deadline exceeded |
| `57P01`, `57P02`, `3D000` | `database_unavailable` | `ErrDatabaseUnavailable` | `false` | Admin/crash shutdown or nonexistent database (`3D000`) |
| `57P03`, Class `08*` (`08000`..`08006`) | `database_unavailable` | `ErrDatabaseUnavailable` | `true` | Starting up / connection exception |
| Transient transport (`io.EOF`, `ErrUnexpectedEOF`, `net.ErrClosed`, `pgconn.ErrConnClosed`, `ECONNREFUSED`, `ECONNRESET`, `ECONNABORTED`, `EPIPE`, `ENETUNREACH`, `EHOSTUNREACH`, non-timeout `*net.OpError`/`*net.DNSError`) | `database_unavailable` | `ErrDatabaseUnavailable` | `true` | Network/socket drop |
| `context.Canceled` | `database_unavailable` | `ErrDatabaseUnavailable` | `false` | Caller canceled |
| `40001`, `40P01` | `""` *(non-readiness)* | `nil` | `true` | Serialization failure / deadlock (query retryable) |
| Other SQLSTATE (e.g. `23505`, `23503`, `23514`) | `""` *(non-readiness)* | `nil` | `false` | Application constraint violation (`*pgconn.PgError` preserved for `errors.As`) |

Note: in HTTP `/health/ready`, `sanitizeReadinessReason` maps any error whose `ReasonOf(err)` is empty or outside the 6 readiness reasons to `database_unavailable`.

## Implemented schema (`migrations/0001_execution.sql`)

The Phase 01 foundation creates the `flowcore` schema and execution tables in PostgreSQL:

- `flowcore.schema_migrations`: forward-only migration ledger (`version`, `name`, SHA-256 `checksum`, `applied_at`).
- `flowcore.jobs`: durable job record (`id`, unique non-blank `idempotency_key` 1–256 bytes, 32-byte `request_hash`, finite `created_at` defaulted via `statement_timestamp()`).
- `flowcore.tasks`: job-scoped work items (`id`, `job_id` FK, non-blank `task_type` 1–128 bytes, `payload` JSONB <= 65,536 bytes, `status` in `queued|running|retry_wait|succeeded|failed`, `attempt_count`, `max_attempts` 1–100, `next_run_at`, `lease_token`, `lease_expires_at`, `finished_at`, `created_at`) with state-machine `CHECK` constraints and `DEFERRABLE INITIALLY DEFERRED` composite FK `task_current_attempt_fk` to `flowcore.task_attempts(task_id, attempt_number, token)`.
- `flowcore.task_attempts`: attempt history (`task_id` FK, `attempt_number` 1–100, unique fencing `token`, non-blank `worker_id` 1–128 bytes, `outcome` in `running|succeeded|retryable_failure|permanent_failure|lease_expired`, `started_at`, `finished_at`).
- Indexes: `task_attempts_one_running_idx` (unique partial index enforcing at most one `running` attempt per task), `tasks_job_status_idx`, `tasks_claim_idx` (`WHERE status IN ('queued','retry_wait')`), and `tasks_expired_lease_idx` (`WHERE status = 'running'`).

## Migration runner (`migrations/migrate.go`, `cmd/migrate`)

- **Ordering**: Embedded `*.sql` files are loaded in lexical filename order matching `^([0-9]{4})_[a-z0-9_]+\.sql$` and must start at `0001` with contiguous numbering and non-empty SQL. `migrations.Expected()` exports the ordered `[]ExpectedMigration` metadata (`Version`, `Name`, `Checksum`) reused at runtime by `Store.VerifySchema`.
- **Locking**: `Apply` opens a single `READ COMMITTED` transaction (`lock_timeout = '30s'`, `statement_timeout = '60s'`) and acquires `pg_advisory_xact_lock(1179406167, 1)` before creating the `flowcore` schema or `flowcore.schema_migrations` ledger.
- **Checksums & ledger validation**: SHA-256 checksums of embedded migration files are compared against `flowcore.schema_migrations`; unknown, renamed, checksum-modified, or noncontiguous ledger entries abort the transaction.
- **Rollback safety**: Executed with `psql -v ON_ERROR_STOP=1` inside one transaction (`BEGIN ... COMMIT`); any SQL or ledger failure rolls back all DDL/DML changes for that run.

### Why `cmd/migrate` uses `PG*` (`psql`) while `cmd/flowcore` uses `FLOWCORE_DATABASE_URL`

`cmd/migrate` retains the Phase 01 `psql -X -w -q -v ON_ERROR_STOP=1` runner using standard libpq variables (`PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE`, and `.pgpass` or `PGPASSWORD`) so migration execution keeps single-transaction `\if :pending` script execution, advisory locking, and separation between elevated migration-owner credentials and least-privilege runtime `FLOWCORE_DATABASE_URL` credentials used by `cmd/flowcore`.

**Operational requirements of `cmd/migrate`:**

- Requires the PostgreSQL `psql` client binary on `PATH`.
- Requires `PGHOST`, `PGPORT` (`1..65535`), `PGUSER`, and `PGDATABASE` (plain database name matching `^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$`).
- Runs inside one transaction with `statement_timeout = '60s'`, so statements prohibited inside transactions (such as `CREATE INDEX CONCURRENTLY`) are not supported by this runner.

## Verified vs unimplemented scope

- **Verified (Phase 01 + Phase 02)**: Schema DDL, indexes, constraints, transactional migrations, advisory-lock serialization, `pgxpool` bounded connectivity, Option B startup, runtime schema/table/privilege/checksum verification, SQLSTATE classification, secret redaction, `/health/live` & `/health/ready`, outage & restart recovery, and ordered shutdown.
- **Unimplemented (deferred to Phase 03+)**: `internal/engine`, `SKIP LOCKED` task claiming, lease heartbeats and expiry sweepers, job submission/status HTTP APIs (`/v1/jobs`), and worker execution.
