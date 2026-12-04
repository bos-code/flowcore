# Status — December 4, 2026

## Verified foundation

- **HTTP scaffold**: `cmd/flowcore` loopback listen-address validation, `/health/live` (200), `/health/ready` (intentionally returns `503 engine_not_configured`), and graceful shutdown tests.
- **Toolchain**: `go 1.27.4` with zero external Go dependencies; `gofmt -l .`, `go vet ./...`, `go test ./...`, and `go build ./...` pass locally.
- **PostgreSQL persistence foundation (`feat/postgres-foundation`, PR #26)**:
  - Schema (`migrations/0001_execution.sql`): `flowcore.jobs`, `flowcore.tasks`, `flowcore.task_attempts`, state/attempt/payload/lease constraints, deferred `task_current_attempt_fk`, and execution/lease partial indexes.
  - Transactional migration runner (`migrations/migrate.go`, `cmd/migrate`): contiguous embedded SQL loading, `pg_advisory_xact_lock`, SHA-256 ledger checks, and rollback on failure.
  - Local Windows PostgreSQL 18.6 integration verification (`127.0.0.1:55432`, disposable cluster): `go test -tags=integration ./migrations -count=1 -v` passed (`32.324s`), cluster restart changed `pg_postmaster_start_time()` (`2026-12-04 02:22:26.401278+01` -> `2026-12-04 02:24:08.300914+01`), idempotent `go run ./cmd/migrate` preserved committed data (`1|1|1|1`).
  - CI pipeline (`.github/workflows/ci.yml` + `scripts/postgres-integration.sh`): runs `verify` (`ubuntu-latest`, `windows-latest`) and `PostgreSQL integration` using an isolated `COMPOSE_PROJECT_NAME`.

## Not yet implemented

- No Go PostgreSQL runtime store (`internal/store/postgres`), execution engine (`internal/engine`), job submission/status HTTP API, `SKIP LOCKED` claim loop, worker runtime, lease heartbeat/expiry recovery, or benchmarks.
- The 1,000-task / two-worker checkpoint acceptance gate in `docs/REQUIREMENTS.md` and `docs/TEST_PLAN.md` has not been executed because the engine, API, and workers are not built yet.
