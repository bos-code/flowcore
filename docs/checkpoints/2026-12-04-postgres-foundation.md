# PostgreSQL foundation checkpoint — December 4, 2026

## Scope

Phase 01 persistence foundation on branch `feat/postgres-foundation` (PR #26):

- Execution schema: `migrations/0001_execution.sql` (`flowcore.jobs`, `flowcore.tasks`, `flowcore.task_attempts`, state/payload/attempt/lease constraints, deferred `task_current_attempt_fk`, partial indexes).
- Transactional migration runner and CLI: `migrations/migrate.go`, `cmd/migrate/main.go`.
- Unit and real-PostgreSQL integration tests: `migrations/migrate_test.go`, `migrations/integration_test.go`.
- CI and isolated Compose verification: `.github/workflows/ci.yml`, `scripts/postgres-integration.sh`, `Makefile`.

## Local verification evidence (Windows)

- **Environment**: Windows `amd64`, Go `go1.27.4 windows/amd64`, PostgreSQL `18.6 on x86_64-windows` (`initdb -U flowcore -A trust -E UTF8 --locale=C`, disposable cluster on `E:\flowcore-pg18`, `127.0.0.1:55432`, database `flowcore_test`).
- **Integration suite**: `go test -tags=integration ./migrations -count=1 -v` exited `0` (`32.324s`; `TestPostgresFoundation` `30.66s`, `TestLoad`, `TestScript`, `TestValidate`):
  - `PASS fresh migration, indexes and concurrent migration serialization`
  - `PASS valid job/task/attempt insertion`
  - `PASS uniqueness, foreign keys, state, attempts, payload and lease constraints`
  - `PASS transaction rollback, failed migration rollback and checksum validation`
  - `PASS repeated migration and record preservation`
  - `PASS TestPostgresFoundation/invalid_connection`
- **Restart & durability check**:
  - `pg_postmaster_start_time()` before restart: `2026-12-04 02:22:26.401278+01`
  - `pg_ctl -D E:\flowcore-pg18 -l E:\flowcore-pg18.log -t 120 restart -w` exited `0`
  - `pg_postmaster_start_time()` after restart: `2026-12-04 02:24:08.300914+01`
  - `go run ./cmd/migrate` exited `0` (schema/ledger notices only, idempotent)
  - Verification query `(schema_migrations, jobs[idempotency_key='integration-seed'], tasks, task_attempts)` returned `1|1|1|1`.
  - Disposable cluster stopped (`pg_ctl stop`) and `E:\flowcore-pg18` removed.

## Unimplemented / unverified boundaries

- No Go runtime store (`internal/store/postgres`), execution engine (`internal/engine`), job submission/status API, worker process, `SKIP LOCKED` claim query, heartbeat renewal, or lease-expiry recovery exists yet.
- No 1,000-task or multi-worker benchmark has been run.
