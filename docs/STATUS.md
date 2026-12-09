# Status — December 9, 2026

## Branch stack & milestone summary

- **Phase 00 (Scaffold, `main` @ `c58193e`)**: PR #1 merged (`cmd/flowcore` loopback HTTP scaffold, `internal/config/config.go`, `internal/api/health.go`, CI workflow).
- **Phase 01 (PostgreSQL schema & migrations, `feat/postgres-foundation` @ `665d1fa`, PR #26, OPEN)**: Schema (`migrations/0001_execution.sql`), transactional `psql` migration runner (`migrations/migrate.go`, `cmd/migrate`), integration tests, and Compose CI (`scripts/postgres-integration.sh`). GitHub Actions CI passed at run `47243796444`.
- **Phase 02 (PostgreSQL connectivity, readiness & graceful shutdown, `feat/database-connectivity` @ `4f84797`, PR #27, OPEN, stacked on `665d1fa`)**:
  - `internal/config/db.go`, `internal/store/postgres/{pool,schema,health,errors}.go`, `internal/api/health.go`, `cmd/flowcore/main.go`, `scripts/phase02-demo.{sh,ps1}`, `scripts/phase02-ci-integration.sh`.
  - GitHub Actions CI passed at run `48034570204` across `verify (ubuntu-latest)`, `verify (windows-latest)`, and `PostgreSQL integration`.
- **Phase 03 (Durable job management, `feat/durable-job-management`, stacked on `4f84797`, local commit `d3f6806`; remote PR/CI pending push)**:
  - **Config & limits (`internal/config/limits.go`, `.env.example`)**: `LimitsConfig`, `DefaultLimitsConfig`, `LoadLimitsConfig`, `LoadLimitsConfigFrom`, `Validate`, `LogValue`/`LogAttrs` for all 7 `FLOWCORE_MAX_*` / `FLOWCORE_DEFAULT_PAGE_LIMIT` bounds.
  - **Domain & canonical fingerprinting (`internal/domain/`)**: `UUID` (`ParseUUID`, `NewUUIDv4`, monotonic RFC 9562 `NewUUIDv7` / `NewBatchUUIDv7`), `CanonicalizeJSON` (NUL-byte/invalid-UTF-8 rejection, `json.Number`, sorted keys), `EstimatePGJSONBTextBytes`, length-prefixed SHA-256 `ComputeRequestFingerprint`, `NormalizeAndValidateSubmission`, `ValidateTaskListQuery`, `DeriveJobStatus` (including `partially_failed`), `ComputeProgressPercent`, `ValidateTaskCounts`, `ValidationError`.
  - **PostgreSQL job store (`internal/store/postgres/jobs.go`, `errors.go`)**: `ErrIdempotencyConflict`, `ErrJobNotFound`, `CreateJob` (`READ COMMITTED` tx + `ON CONFLICT (idempotency_key) DO NOTHING` + `unnest` batch insert), `GetJobProgress` (single `LEFT JOIN` aggregate query), and `ListJobTasks` (5-status `UNION ALL Merge Append` keyset pagination over `tasks_job_status_idx`, omitting `payload` and `lease_token`).
  - **HTTP API & wiring (`internal/api/jobs.go`, `errors.go`, `cmd/flowcore/main.go`)**: `NewServerHandler` mounting `/health/*` + `POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks`, `X-Request-Id` correlation, `415`/`413`/`400`/`404`/`409`/`500`/`503` structured `APIErrorResponse` envelope, and structured `slog` request logging.
  - **Tooling, CI, benchmarks & acceptance (`scripts/phase03-demo.{sh,ps1}`, `scripts/phase03-ci-integration.sh`, `.github/workflows/ci.yml`, `cmd/flowcore/phase03_acceptance_test.go`)**: 22-step compiled binary + PostgreSQL outage/restart acceptance, `EXPLAIN (ANALYZE, BUFFERS)` verification, and Go store + live HTTP persistence benchmarks.

## Verification status (`feat/durable-job-management`)

- **Local verification (passed at `d3f6806`)**:
  - `gofmt -l .`, `go vet ./...`, `go test -count=1 ./...`, `go build ./...`, `go test -tags=integration -run='^$' ./...`
  - `go test -tags=integration -p 1 -count=1 -v ./internal/store/postgres ./internal/api ./cmd/flowcore`: **`244` PASS, `0` SKIP**.
  - `go test -tags=integration -count=1 -v ./migrations`: **PASS (`0` skips)** on fresh PostgreSQL `18.6` cluster.
  - Real PostgreSQL `18.6` (`windows/amd64`, Go `1.27.4`) 22-step compiled binary + `pg_ctl` stop/start persistence verification, `EXPLAIN (ANALYZE, BUFFERS)` plans, and Section 11 persistence benchmarks (`docs/BENCHMARKS.md`).
- **Remote GitHub Actions CI**:
  - PR #26 (`feat/postgres-foundation` @ `665d1fa`): CI passed at run `47243796444` (OPEN).
  - PR #27 (`feat/database-connectivity` @ `4f84797`): CI passed at run `48034570204` across `verify (ubuntu-latest)`, `verify (windows-latest)`, and `PostgreSQL integration` (OPEN).
  - `feat/durable-job-management`: **remote PR/CI pending push** (`scripts/phase03-ci-integration.sh` is wired in `.github/workflows/ci.yml` and ready to run on push).

## Not yet implemented (deferred to Phase 04+)

- `SKIP LOCKED` worker claiming (`POST /v1/workers/claim`), task lease heartbeats (`POST /v1/tasks/{id}/heartbeat`), completion/failure endpoints (`POST /v1/tasks/{id}/complete`, `POST /v1/tasks/{id}/fail`), lease-expiry sweeper, bounded retry/backoff scheduler, `internal/engine`, `cmd/worker`, and the two-worker / 1,000-task execution acceptance gate.
- Phase 03 benchmarks measure **durable job/task persistence throughput only** — worker execution throughput (`tasks/sec` completed) is not yet implemented or measured.
