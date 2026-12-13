# Persistence

## Implemented schema (`migrations/0001_execution.sql`)

The Phase 01 foundation creates the `flowcore` schema and execution tables in PostgreSQL:

- `flowcore.schema_migrations`: forward-only migration ledger (`version`, `name`, SHA-256 `checksum`, `applied_at`).
- `flowcore.jobs`: durable job record (`id`, unique non-blank `idempotency_key` 1–256 bytes, 32-byte `request_hash`, finite `created_at` defaulted via `statement_timestamp()`).
- `flowcore.tasks`: job-scoped work items (`id`, `job_id` FK, non-blank `task_type` 1–128 bytes, `payload` JSONB <= 65,536 bytes, `status` in `queued|running|retry_wait|succeeded|failed`, `attempt_count`, `max_attempts` 1–100, `next_run_at`, `lease_token`, `lease_expires_at`, `finished_at`, `created_at`) with state-machine `CHECK` constraints and `DEFERRABLE INITIALLY DEFERRED` composite FK `task_current_attempt_fk` to `flowcore.task_attempts(task_id, attempt_number, token)`.
- `flowcore.task_attempts`: attempt history (`task_id` FK, `attempt_number` 1–100, unique fencing `token`, non-blank `worker_id` 1–128 bytes, `outcome` in `running|succeeded|retryable_failure|permanent_failure|lease_expired`, `started_at`, `finished_at`).
- Indexes: `task_attempts_one_running_idx` (unique partial index enforcing at most one `running` attempt per task), `tasks_job_status_idx`, `tasks_claim_idx` (`WHERE status IN ('queued','retry_wait')`), and `tasks_expired_lease_idx` (`WHERE status = 'running'`).

## Migration runner (`migrations/migrate.go`, `cmd/migrate`)

- **Ordering**: Embedded `*.sql` files are loaded in lexical filename order matching `^([0-9]{4})_[a-z0-9_]+\.sql$` and must start at `0001` with contiguous numbering and non-empty SQL.
- **Locking**: `Apply` opens a single `READ COMMITTED` transaction (`lock_timeout = '30s'`, `statement_timeout = '60s'`) and acquires `pg_advisory_xact_lock(1179406167, 1)` before creating the `flowcore` schema or `flowcore.schema_migrations` ledger.
- **Checksums & ledger validation**: SHA-256 checksums of embedded migration files are compared against `flowcore.schema_migrations`; unknown, renamed, checksum-modified, or noncontiguous ledger entries abort the transaction.
- **Rollback safety**: Executed with `psql -v ON_ERROR_STOP=1` inside one transaction (`BEGIN ... COMMIT`); any SQL or ledger failure rolls back all DDL/DML changes for that run.

### Why `psql`-backed migrations are kept for now

The repository currently maintains zero external Go module dependencies (`go.mod` only declares `go 1.27.4`) until the Go store/engine phase selects and adds a PostgreSQL driver. Keeping `psql` as the Phase 01 migration executor avoids introducing a driver prematurely while still providing real transactional migrations, advisory locking, and SHA-256 verification.

**Operational limitations of the `psql` runner:**

- Requires the PostgreSQL `psql` client binary on `PATH`.
- Requires `PGHOST`, `PGPORT` (`1..65535`), `PGUSER`, and `PGDATABASE` (a plain database name matching `^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$`; connection URIs are rejected).
- Invokes `psql -X -w` (ignores `.psqlrc` and never prompts interactively), so passwords or credentials must be supplied via `.pgpass`, `PGPASSWORD`, or non-interactive auth (`trust`/TLS client cert).
- Runs all pending migrations inside a single transaction with `statement_timeout = '60s'`, so statements prohibited inside transactions (such as `CREATE INDEX CONCURRENTLY`) are not supported by this runner.

## Verified vs unimplemented scope

- **Verified**: DDL schema creation, indexes, concurrent migration advisory-lock serialization, constraint/FK rejection (`23503`, `23505`, `23514`), failed-migration rollback, checksum-drift detection, idempotent re-runs, and restart persistence on PostgreSQL 18.6 (`127.0.0.1:55432`) via `migrations/integration_test.go` and `cmd/migrate`.
- **Unimplemented (proposed for Phase 02+)**: `internal/store/postgres`, `internal/engine`, `SKIP LOCKED` task claiming, lease heartbeats and expiry sweepers, job submission/status APIs, and worker execution.
