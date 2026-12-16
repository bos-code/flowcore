# Persistence and Database Connectivity

## Driver and connection pool (`pgx/v5` + `pgxpool`)

FlowCore uses `github.com/jackc/pgx/v5` (`v5.13.0`) and `github.com/jackc/puddle/v2` (`v2.2.3`) in `internal/store/postgres` (`Store`), which owns a single bounded `*pgxpool.Pool` with `RuntimeParams["application_name"] = "flowcore"`.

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

---

## Phase 03 Job & Task Persistence Queries (`internal/store/postgres/jobs.go`)

All Phase 03 runtime queries execute through parameterized SQL (`$N`) over `*pgxpool.Pool` inside `WithQueryTimeout(ctx)` and never execute `CREATE`, `ALTER`, or `DROP` DDL.

### 1. Transactional Job Creation & Idempotency (`CreateJob`)

`Store.CreateJob(ctx, sub)` opens a `READ COMMITTED` transaction (`s.pool.BeginTx`) and runs `createJobInTx`:

1. **Idempotent insert attempt (`insertJobSQL`)**:
   ```sql
   INSERT INTO flowcore.jobs (id, idempotency_key, request_hash)
   VALUES ($1, $2, $3)
   ON CONFLICT (idempotency_key) DO NOTHING
   RETURNING id, created_at
   ```
   - **Win path**: if `RETURNING` yields a row, `batchInsertTasksSQL` inserts all tasks in a single round-trip via `unnest`:
     ```sql
     INSERT INTO flowcore.tasks (id, job_id, task_type, payload, max_attempts)
     SELECT t.id, $2, t.task_type, t.payload::jsonb, t.max_attempts
     FROM unnest($1::uuid[], $3::text[], $4::text[], $5::int4[])
          AS t(id, task_type, payload, max_attempts)
     ```
     and commits the transaction (`tx.Commit`) before returning `AcceptedJob{Deduplicated: false, Status: "queued"}`. Any task batch failure (e.g., `23505`, `23514`, `22P02`) or mid-transaction outage/cancellation rolls back both `flowcore.jobs` and `flowcore.tasks`.
   - **Conflict / replay path (`pgx.ErrNoRows`)**: under PostgreSQL `READ COMMITTED`, `ON CONFLICT DO NOTHING` waits for any concurrent transaction inserting the same `idempotency_key` to commit or roll back. Once `ErrNoRows` returns, the existing row is guaranteed committed and visible:
     - `selectJobByIdempotencyKeySQL` loads `(id, request_hash, created_at)`. (In the rare race where a concurrent loser rolled back or row visibility changed, `errRetryConcurrentIdempotency` triggers one bounded retry).
     - `bytes.Equal(existingHash, sub.RequestHash[:])` compares the 32-byte SHA-256 request fingerprints. Mismatch returns `ErrIdempotencyConflict` (`409 Conflict`).
     - Match runs `selectTaskCountsByJobSQL`, rolls back the read-only tx cleanly, and returns `AcceptedJob{Deduplicated: true}` with derived job status and task count.

### 2. Consistent Snapshot Job Progress (`GetJobProgress`)

`Store.GetJobProgress(ctx, jobID)` executes a single read query (`selectJobProgressSQL`):

```sql
SELECT
    j.id,
    j.idempotency_key,
    j.created_at,
    COUNT(t.id)::bigint AS total_tasks,
    COUNT(*) FILTER (WHERE t.status = 'queued')::bigint AS queued_tasks,
    COUNT(*) FILTER (WHERE t.status = 'running')::bigint AS running_tasks,
    COUNT(*) FILTER (WHERE t.status = 'retry_wait')::bigint AS retry_wait_tasks,
    COUNT(*) FILTER (WHERE t.status = 'succeeded')::bigint AS succeeded_tasks,
    COUNT(*) FILTER (WHERE t.status = 'failed')::bigint AS failed_tasks
FROM flowcore.jobs j
LEFT JOIN flowcore.tasks t ON t.job_id = j.id
WHERE j.id = $1
GROUP BY j.id, j.idempotency_key, j.created_at
```

- Single PostgreSQL statement snapshot guarantees `total_tasks == queued + running + retry_wait + succeeded + failed`.
- Missing job returns `ErrJobNotFound` (`404 Not Found`); zero UUID is rejected pre-query with `domain.ValidationError` (`invalid_job_id`, `400 Bad Request`).

### 3. Index-Backed Keyset Pagination (`ListJobTasks`)

`flowcore.tasks` (`migrations/0001_execution.sql`) has `PRIMARY KEY (id)` (`tasks_pkey`) and `CREATE INDEX tasks_job_status_idx ON flowcore.tasks(job_id, status, id)`.

- **Why 5-branch `UNION ALL` instead of `WHERE job_id = $1 AND ($2::text IS NULL OR status = $2) ORDER BY id ASC`**:
  With sequential RFC 9562 UUIDv7 IDs across many jobs, an unfiltered `WHERE job_id = $1 ORDER BY id ASC LIMIT $2` tempts PostgreSQL to scan `tasks_pkey` (`id` order) looking for `job_id = $1`, causing `O(total_table_rows)` scans (`180.5 ms/op` observed in initial benchmarking; see [defects](DEFECTS.md) `P3-001` and [ADR-031](DECISIONS.md#adr-031-explicit-5-status-union-all-merge-append-keyset-pagination-over-tasks_job_status_idx)).
- **Implemented 4-query split in `internal/store/postgres/jobs.go`**:
  - **Status-filtered** (`listJobTasksFilteredNoCursorSQL`, `listJobTasksFilteredCursorSQL`): direct `Index Scan` on `tasks_job_status_idx` (`WHERE job_id = $1 AND status = $2 [AND id > $3] ORDER BY id ASC LIMIT $N`).
  - **Unfiltered** (`listJobTasksUnfilteredNoCursorSQL`, `listJobTasksUnfilteredCursorSQL`): 5-way `UNION ALL` over the 5 valid statuses (`queued`, `running`, `retry_wait`, `succeeded`, `failed`), each capped at `LIMIT $fetchLimit` (`limit + 1`), merged by `Merge Append` (`ORDER BY id ASC LIMIT $fetchLimit`).
- **Lookahead + existence disambiguation**: fetches `limit + 1` rows; if `len(items) > limit`, sets `has_more = true` and `next_cursor = pageItems[limit-1].ID`. If `len(items) == 0`, runs `jobExistsSQL` (`SELECT EXISTS (SELECT 1 FROM flowcore.jobs WHERE id = $1)`) so nonexistent jobs return `ErrJobNotFound` (`404`) while existing jobs with empty filters return `200` with `tasks: []`.
- **Omitted columns**: `payload` and `lease_token` are never selected by `ListJobTasks`.

### Measured PostgreSQL 18.6 `EXPLAIN (ANALYZE, BUFFERS)` Findings

Captured from `TestPhase03_ExplainAnalyzeQueryPlans` (`internal/store/postgres/jobs_integration_test.go`, PG `18.6` `windows/amd64`):

| Query | Plan Structure | Measured Execution & Buffers |
|---|---|---|
| `CreateJob_unnest_1000` | `Insert on flowcore.tasks` <- `Function Scan on t` (`1,000` rows in `6.703 ms`) + `tasks_job_id_fkey` trigger (`30.791 ms`) | `93.165 ms`, `shared hit=7142 dirtied=37 written=37` |
| `GetJobProgress_1000` | `HashAggregate` <- `Nested Loop Left Join` | `2.680 ms`, `shared hit=59` |
| `ListJobTasks_unfiltered_page1` | `Merge Append` (`LIMIT 201`) across 5 `tasks_job_status_idx` branches | `1.464 ms`, `shared hit=38` (`1.071 ms`, `shared hit=219` on 50-job / 50,000-row table) |
| `ListJobTasks_unfiltered_page2_cursor` | `Merge Append` (`LIMIT 201`, `id > cursor`) | `0.513 ms`, `shared hit=15` |
| `ListJobTasks_filtered_queued_cursor` | `Index Scan` on `tasks_job_status_idx` | `0.302 ms`, `shared hit=7` |

---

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
| `ErrIdempotencyConflict`, `ErrJobNotFound`, `domain.ErrValidation` | `""` *(application)* | Preserved directly | `false` | Returned directly without wrapping as readiness failures |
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
| `23514`, `22P02` (in `classifyCreateJobError`) | `""` *(validation)* | `domain.ErrValidation` | `false` | Sanitized `constraint_violation` without echoing payload |
| Other SQLSTATE (e.g. `23505`, `23503`) | `""` *(non-readiness)* | `nil` | `false` | Application constraint violation (`*pgconn.PgError` preserved for `errors.As`) |

Note: in HTTP `/health/ready`, `sanitizeReadinessReason` maps any error whose `ReasonOf(err)` is empty or outside the 6 readiness reasons to `database_unavailable`.

## Implemented schema (`migrations/0001_execution.sql`)

The Phase 01 foundation creates the `flowcore` schema and execution tables in PostgreSQL:

- `flowcore.schema_migrations`: forward-only migration ledger (`version`, `name`, SHA-256 `checksum`, `applied_at`).
- `flowcore.jobs`: durable job record (`id`, unique non-blank `idempotency_key` 1–256 bytes, 32-byte `request_hash`, finite `created_at` defaulted via `statement_timestamp()`).
- `flowcore.tasks`: job-scoped work items (`id`, `job_id` FK, non-blank `task_type` 1–128 bytes, `payload` JSONB <= 65,536 bytes, `status` in `queued|running|retry_wait|succeeded|failed`, `attempt_count`, `max_attempts` 1–100, `next_run_at`, `lease_token`, `lease_expires_at`, `finished_at`, `created_at`) with state-machine `CHECK` constraints and `DEFERRABLE INITIALLY DEFERRED` composite FK `task_current_attempt_fk` to `flowcore.task_attempts(task_id, attempt_number, token)`.
- `flowcore.task_attempts`: attempt history (`task_id` FK, `attempt_number` 1–100, unique fencing `token`, non-blank `worker_id` 1–128 bytes, `outcome` in `running|succeeded|retryable_failure|permanent_failure|lease_expired`, `started_at`, `finished_at`).
- Indexes: `task_attempts_one_running_idx` (unique partial index enforcing at most one `running` attempt per task), `tasks_job_status_idx`, `tasks_claim_idx` (`WHERE status IN ('queued','retry_wait')`), and `tasks_expired_lease_idx` (`WHERE status = 'running'`).

## Phase 04 schema additions (`migrations/0002_execution_results.sql`)

Additive and nullable with no defaults, so `ADD COLUMN` is catalog-only and no row is rewritten. Every constraint below is added `NOT VALID`: PostgreSQL enforces it on every `INSERT` and `UPDATE` from then on, but skips the full-table validation scan that would otherwise run while the migration holds `ACCESS EXCLUSIVE` on `tasks` and `task_attempts`. This is safe because every pre-existing row has `NULL` in every new column, which satisfies every one of these constraints. An operator who wants `convalidated = true` can run `ALTER TABLE ... VALIDATE CONSTRAINT ...` later; it takes only `SHARE UPDATE EXCLUSIVE` and does not block reads or writes. Splitting validation into its own transaction inside the runner was not done, because the runner applies all pending migrations in one transaction by design.

- `task_attempts.heartbeat_at`, `task_attempts.lease_expires_at`: finite timestamps when set (`task_attempts_heartbeat_at_finite`, `task_attempts_lease_expires_at_finite`).
- `task_attempts.error_code` (1–64 bytes, `task_attempts_error_code_length`) and `task_attempts.error_message` (≤ 1024 bytes, `task_attempts_error_message_length`): allowed only on `retryable_failure`, `permanent_failure` or `lease_expired` attempts (`task_attempts_error_only_on_failure`); a message needs a code (`task_attempts_message_needs_code`).
- `tasks.result` (`jsonb`, ≤ 65536 bytes as text, `tasks_result_length`): allowed only on `succeeded` tasks (`tasks_result_only_on_success`). The API cap (`FLOWCORE_MAX_TASK_RESULT_BYTES`, default 16384) is lower.
- A server built with `0002` reports `schema_incompatible` against a database migrated only to `0001`, and the reverse (`TestValidateLedgerPhase04Compatibility`). The upgrade from a `0001` database with rows is covered by `TestPostgresFoundation`.

## Phase 04 execution queries (`internal/store/postgres/execution.go`)

Every call runs in one `READ COMMITTED` transaction with `SET LOCAL statement_timeout` set to `FLOWCORE_DB_QUERY_TIMEOUT`. Lease times always come from the database clock.

- **Claim**: one statement. For each requested task type, a `LATERAL` subquery reads `tasks_claim_idx` in `(next_run_at, id)` order with `LIMIT max_tasks FOR UPDATE SKIP LOCKED`; the outer query keeps the earliest `max_tasks`. It inserts one `running` attempt per row (`lease_expires_at = clock_timestamp() + lease`) and moves the task to `running`. Eligibility uses `next_run_at <= statement_timestamp()` so the bound is an index condition. With more than one type, rows locked for a type but cut by the outer `LIMIT` stay locked, unclaimed, until the transaction commits.
- **Heartbeat**: one statement that extends the task lease only when status is `running`, the token matches and the lease has not expired, and copies the new expiry to the attempt.
- **Complete / fail**: `SELECT ... FOR UPDATE` on the task, then one of: apply the transition (live lease); recover the expired lease and commit, then return `lease_lost`; replay a finished attempt of the same task and outcome class; or return `lease_lost` / `attempt_already_finished`.
- **Sweep**: `SELECT ... FOR UPDATE SKIP LOCKED` on expired running tasks in `(lease_expires_at, id)` order with a batch `LIMIT` (`lease_expires_at < statement_timestamp()`, an index condition; a lease that expires during the statement waits for the next sweep), then two set-based updates over `unnest` arrays. Retry delays are computed in Go and passed as milliseconds.

Plans below were captured on local PostgreSQL 16.15 with 100,000 queued tasks (75,000 of type `synthetic`, all due), `ANALYZE`d, `max_tasks = 32`. They are a plan check, not a benchmark; Phase 04 benchmarks (P7) run on the CI PostgreSQL 18 image.

Single-statement `ORDER BY` over all types (rejected): `Seq Scan` on `tasks` → `Sort` (external merge, 2,944 kB on disk) → `LockRows` → `Limit`; 21.8 ms for 32 rows, growing with the backlog.

Adopted claim (one type):

```
Limit -> Sort (quicksort 27kB) -> Nested Loop
  -> Function Scan on unnest tt
  -> Subquery Scan -> Limit -> LockRows
     -> Index Scan using tasks_claim_idx on tasks
          Index Cond: ((task_type = tt.task_type) AND (next_run_at <= statement_timestamp()))
          Filter: (status = ANY ('{queued,retry_wait}'::text[]))
Execution Time: 0.175 ms
```

Sweep:

```
Limit -> LockRows -> Index Scan using tasks_expired_lease_idx on tasks
  Index Cond: (lease_expires_at < statement_timestamp())
  Filter: (status = 'running'::text)
```

Heartbeat, complete and fail look tasks up by primary key and attempts by `(task_id, token)` through the `task_attempts.token` unique index.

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

- **Verified (Phase 01–03)**: Schema DDL, indexes, constraints, transactional migrations, advisory-lock serialization, `pgxpool` bounded connectivity, Option B startup, runtime schema/table/privilege/checksum verification, SQLSTATE classification, secret redaction, `/health/live` & `/health/ready`, `CreateJob` transactional + `unnest` persistence & idempotency, `GetJobProgress`, `ListJobTasks` keyset pagination, outage & restart recovery, and ordered shutdown.
- **Implemented in Phase 04 P2–P4**: `SKIP LOCKED` task claiming, lease heartbeats, complete/fail, the expiry sweeper (`internal/engine`) and the worker endpoints.
- **Unimplemented (Phase 04 P5+)**: the Go SDK and `cmd/worker` execution.

## Phase 04 execution evidence

Claims, attempt state, heartbeat renewal and lease recovery use the database clock and transactional state changes. The worker SDK talks to the API; it never receives database credentials. See the [Phase 04 execution specification](phases/PHASE_04.md) and [raw query plans](checkpoints/phase04-mac-2026-12-16/benchmark.log). The owner-machine benchmark used PostgreSQL 16.16; the full integration gate still uses PostgreSQL 18.7.
