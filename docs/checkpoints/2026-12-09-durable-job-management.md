# Durable job management checkpoint — December 9, 2026

## Scope & branch stack relationship

Phase 03 durable job management on branch **`feat/durable-job-management`** (local implementation & test commit `d3f6806`), stacked in a 3-PR dependency chain:

- `main` (`c58193e`, Phase 00 scaffold)
  -> **PR #26 `feat/postgres-foundation`** (`665d1fa`, OPEN, CI passed at run `47243796444`)
  -> **PR #27 `feat/database-connectivity`** (`4f84797`, OPEN, CI passed at run `48034570204` across `verify (ubuntu-latest)`, `verify (windows-latest)`, `PostgreSQL integration`)
  -> **`feat/durable-job-management`** (Phase 03; remote PR & CI pending push).

### Implemented Phase 03 components

- **Limits configuration (`internal/config/limits.go`, `.env.example`)**: `LimitsConfig`, `DefaultLimitsConfig`, `LoadLimitsConfig`, `LoadLimitsConfigFrom`, `Validate`, `LogValue`/`LogAttrs` covering `FLOWCORE_MAX_REQUEST_BODY_BYTES` (`16 MiB` default, `1024..64 MiB`), `FLOWCORE_MAX_TASKS_PER_JOB` (`5000` default, `1..10000`), `FLOWCORE_MAX_TASK_PAYLOAD_BYTES` (`65536`), `FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES` (`256`), `FLOWCORE_MAX_TASK_TYPE_BYTES` (`128`), `FLOWCORE_DEFAULT_PAGE_LIMIT` (`100`), and `FLOWCORE_MAX_PAGE_LIMIT` (`200` default, `1..1000`).
- **Domain & canonical fingerprinting (`internal/domain/`)**:
  - `uuid.go`: `ParseUUID`, `NewUUIDv4`, and lock-minimized monotonic RFC 9562 `NewUUIDv7` / `NewBatchUUIDv7`.
  - `fingerprint.go`: `CanonicalizeJSON` (NUL-byte/invalid-UTF-8 rejection, `json.Number`, sorted keys), `EstimatePGJSONBTextBytes`, length-prefixed SHA-256 `ComputeRequestFingerprint`.
  - `job.go` & `validate.go`: `NormalizeAndValidateSubmission`, `ValidateTaskListQuery`, `DeriveJobStatus` (including `partially_failed`), `ComputeProgressPercent`, `ValidateTaskCounts`, `ValidationError`.
- **PostgreSQL durable job store (`internal/store/postgres/jobs.go`, `errors.go`)**:
  - `ErrIdempotencyConflict` & `ErrJobNotFound` (excluded from readiness failure mapping in `ReasonOf`).
  - `CreateJob`: `READ COMMITTED` tx with `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, created_at`, single-statement `unnest` task batch insert, concurrency-safe deduplication (`200`) and conflict detection (`409`), plus `classifyCreateJobError` mapping `23514`/`22P02` to sanitized `domain.ErrValidation`.
  - `GetJobProgress`: single `LEFT JOIN` aggregate query (`selectJobProgressSQL`).
  - `ListJobTasks`: 4-query split using direct `Index Scan` (filtered) and 5-status `UNION ALL Merge Append` (unfiltered) over `tasks_job_status_idx` (`payload` and `lease_token` omitted).
- **HTTP API & wiring (`internal/api/jobs.go`, `errors.go`, `cmd/flowcore/main.go`)**:
  - `NewServerHandler` mounting `/health/live`, `/health/ready`, `POST /v1/jobs`, `GET /v1/jobs/{id}`, and `GET /v1/jobs/{id}/tasks`.
  - `X-Request-Id` validation/generation, `415` media check, `http.MaxBytesReader` (`413`), strict JSON decoding (`400 invalid_json`), structured `APIErrorResponse` envelope, and sanitized `slog` request logging.
- **CI, demos & verification (`scripts/phase03-demo.{sh,ps1}`, `scripts/phase03-ci-integration.sh`, `.github/workflows/ci.yml`, `cmd/flowcore/phase03_acceptance_test.go`)**.

---

## Verification evidence (`d3f6806`)

### Local toolchain & unit checks (Go `1.27.4 windows/amd64`)

- `gofmt -l .` -> clean (`0` files)
- `go vet ./...` -> exit `0`
- `go test -count=1 ./...` -> all packages PASS (`cmd/flowcore`, `internal/api`, `internal/config`, `internal/domain`, `internal/store/postgres`, `migrations`)
- `go build ./...` -> exit `0`
- `go test -tags=integration -run='^$' ./...` -> exit `0`

### Local real PostgreSQL `18.6` integration & acceptance (`FLOWCORE_INTEGRATION_TEST=1`)

- `go test -tags=integration -p 1 -count=1 -v ./internal/store/postgres ./internal/api ./cmd/flowcore`: **`244` PASS, `0` SKIP**.
- `go test -tags=integration -count=1 -v ./migrations`: **PASS (`0` skips)** on fresh PostgreSQL `18.6` cluster.
- **22-step compiled `flowcore.exe` + real `pg_ctl` restart persistence verification**:
  - `1,000`-task job created (`201`), verified in PG (`1` job, `1,000` queued tasks).
  - `GET /v1/jobs/{id}` (`200`) and `GET /v1/jobs/ffffffff-ffff-ffff-ffff-ffffffffffff` (`404`), `00000000-...` (`400`).
  - `GET /v1/jobs/{id}/tasks?limit=200` iterated `5` pages -> `1,000` unique strictly ascending UUIDv7 IDs.
  - Identical & reordered-key JSON replays -> `200 deduplicated=true`; conflicting payload -> `409 idempotency_conflict`; zero extra DB rows.
  - `10`-way concurrent duplicate `POST /v1/jobs` burst -> `1`x`201` + `9`x`200`, shared `job_id`, `1` job + `10` tasks in PG.
  - `flowcore.exe` graceful stop & restart -> `1,000` queued tasks intact.
  - Real `pg_ctl stop` outage detection (`2.4145s`) -> `/health/ready=503 database_unavailable`, `/health/live=200 alive`, `POST=503`; `pg_ctl start` recovery (`1.2421s`, probe `149.80ms`) -> `/health/ready=200`, `1,000` tasks & replay `200` intact.
  - Clean shutdown (`CTRL_BREAK_EVENT`) -> exit `0`, `0` leaked `pg_stat_activity` sessions.

### Section 11 Persistence Benchmarks & `EXPLAIN (ANALYZE, BUFFERS)` (`windows/amd64`, Go `1.27.4`, PG `18.6`, i5-6200U @ 2.30GHz, 7.9 GB RAM, `MaxConns=10`, `MinConns=0`)

> **Critical distinction**: All numbers below measure **durable job/task persistence throughput only** — worker task execution (`SKIP LOCKED`, workers, retries, leases) is **unimplemented until Phase 04+**.

| Workload | Scope / Iters | Avg / Ops/s | Tasks/s (persisted) | `p50` | `p95` | `p99` |
|---|---:|---:|---:|---:|---:|---:|
| Store `create_job_100_tasks` | `129` iters | `15.83 ms/op` / `63.14 ops/s` | `6,314` | `11.71 ms` | `39.83 ms` | `52.00 ms` |
| Store `create_job_1000_tasks` | `30` iters | `88.91 ms/op` / `11.25 ops/s` | `11,248` | `74.18 ms` | `133.0 ms` | `164.6 ms` |
| Store `create_job_5000_tasks` | `6` iters | `343.79 ms/op` / `2.914 ops/s` | `14,568` | `341.8 ms` | `351.0 ms` | `351.0 ms` |
| Store `get_job_progress_1000_tasks` | `946` iters | `3.487 ms/op` / `286.9 ops/s` | — | `2.135 ms` | `6.803 ms` | `42.81 ms` |
| Store `list_job_tasks_page200_of_1000` | `1,680` iters | `1.596 ms/op` / `626.9 ops/s` | — | `1.038 ms` | `4.605 ms` | `10.40 ms` |
| Store `create_job_100_tasks_concurrent_8` | `391` iters | `6.538 ms/op` / `152.9 ops/s` | `15,291` | `32.66 ms` | `85.44 ms` | `674.2 ms` |
| HTTP `POST /v1/jobs` (`100` tasks) | `50` iters | `82.52 ops/s` | `8,251.9` | `11.813 ms` | `13.606 ms` | `15.887 ms` |
| HTTP `POST /v1/jobs` (`1,000` tasks) | `20` iters | `13.21 ops/s` | `13,213.4` | `82.407 ms` | `86.871 ms` | `86.871 ms` |
| HTTP `POST /v1/jobs` (`5,000` tasks) | `8` iters | `2.58 ops/s` | `12,914.8` | `356.824 ms` | `423.566 ms` | `423.566 ms` |
| HTTP `GET /v1/jobs/{id}` (`1,000` tasks) | `200` iters | `331.80 ops/s` | — | `2.731 ms` | `4.604 ms` | `11.122 ms` |
| HTTP `GET /v1/jobs/{id}/tasks?limit=200` | `200` iters | `289.04 ops/s` | — | `2.999 ms` | `6.406 ms` | `7.100 ms` |
| HTTP `POST /v1/jobs` (`100` x `10`-client burst) | `50` iters | `45.35 ops/s` | `4,534.6` | `110.547 ms` | `687.257 ms` | `750.945 ms` |

- `flowcore.exe` memory & connections: idle `WorkingSet64=15.46 MB` / `PrivateMemorySize64=46.76 MB`; post-load `WorkingSet64=18.51 MB` / `PrivateMemorySize64=53.05 MB`, `CPU=2.406s`, `max pg_stat_activity=10`, post-shutdown `0`.
- `EXPLAIN (ANALYZE, BUFFERS)`:
  - `CreateJob_unnest_1000`: `Insert on tasks`, `Function Scan on t` 1,000 rows in `6.703 ms`, `tasks_job_id_fkey` trigger `30.791 ms`, execution `93.165 ms`, `shared hit=7142 dirtied=37 written=37`.
  - `GetJobProgress_1000`: `HashAggregate` + `Nested Loop Left Join`, `2.680 ms`, `shared hit=59`.
  - `ListJobTasks_unfiltered_page1`: `Merge Append` (`LIMIT 201`), `1.464 ms`, `shared hit=38` (`1.071 ms`, `shared hit=219` on 50-job / 50,000-row table).
  - `ListJobTasks_unfiltered_page2_cursor`: `0.513 ms`, `shared hit=15`.
  - `ListJobTasks_filtered_queued_cursor`: `Index Scan`, `0.302 ms`, `shared hit=7`.
- **Resolved defects (`docs/DEFECTS.md`)**: `P3-001` (`ListJobTasks` `tasks_pkey` full scan fixed via 5-status `UNION ALL Merge Append`, **113x** throughput / **131x** `p50` improvement), `P3-002` (demo Step 7 zero-UUID `400` vs `ffffffff-...` `404`), and `P3-003` (`TestDB014` warm `MinConns=2`).

## Remote CI & unimplemented Phase 04+ scope

- **Remote CI**: `feat/durable-job-management` has not been pushed yet; remote PR #28 creation and GitHub Actions CI execution (`scripts/phase03-ci-integration.sh` against `postgres:18.7`) are pending push.
- **Unimplemented (Phase 04+)**: `SKIP LOCKED` task claiming (`POST /v1/workers/claim`), lease heartbeats (`POST /v1/tasks/{id}/heartbeat`), task complete/fail endpoints, bounded retries/backoff, lease-expiry sweeper, `internal/engine`, `cmd/worker`, and the two-worker / 1,000-task execution acceptance gate.
