# Changelog

## Unreleased

### Phase 04 P6 — M01 crash-recovery acceptance (`test/phase04-m01-acceptance`)

- Added `test/m01` (build tag `m01`) and `scripts/phase04-m01.sh`: compiled server and two workers, 1,000 synthetic tasks, a `SIGKILL`ed worker, a `SIGSTOP`ed worker past its lease and a server restart, reconciled from SQL and the effect store. Each run writes a JSON report; the script runs three in a row and fails on any failed, skipped or missing run.
- CI: the PostgreSQL job runs M01 three times and uploads the reports as the `phase04-m01-reconciliation` artefact (job timeout 15 → 25 minutes).
- CI fix: the PostgreSQL health check and the scripts' readiness waits now use `pg_isready -h 127.0.0.1`. Over the socket they could pass on the image's temporary init server, so a script connected just before that server restarted and lost its connection (seen once in this PR's CI, in the Phase 03 step).
- Added `TestPhase04AckOutageLeavesNoPartialTransition` (F5, ack side) and `TestWorkerIgnoresServerClockSkew` (F9). `docs/TEST_PLAN.md` maps F1–F12 to tests.

### Phase 04 P5 — Go SDK and worker (`feat/phase04-go-sdk-worker`)

- Added `sdk/go/flowcore`: `Client` for the worker endpoints and `Worker` with a handler registry. Plain errors are retryable, `Permanent(err)` is not, and a panic is reported as retryable `handler_panic`. The worker claims only up to its free slots, heartbeats each task, cancels a handler on `lease_lost` without acking, retries acks on network and 5xx errors until the lease would expire (relying on server replay), and turns `result_too_large` or `invalid_result` into a permanent fail.
- Shutdown: stop claiming, keep heartbeating, wait up to the drain timeout (default 25s), then cancel handlers and report retryable `worker_shutdown`. Heartbeats stop at that cancel, so a handler that ignores it cannot hold its lease; the sweeper recovers the task.
- Hardening: the client never follows redirects (the token stays on the configured host), rejects base URLs with a query, fragment or user info, and sizes the claim response limit to the batch. A rejected claim (any non-retryable 4xx) stops `Run` with that error. A failed heartbeat is retried after a quarter interval. A fail rejected for message length is resent with a 64-byte message. Worker IDs that contain the token and task types with surrounding spaces are rejected.
- Added `cmd/worker` with synthetic handlers only (`synthetic.noop`, `sleep`, `flaky`, `permanent_fail`, `effect`) and `internal/testkit/effects`, a test-only effect store with one file per task ID.
- SDK unit tests against an `httptest` server, and an integration test with two workers against the real API, store and sweeper.

### Phase 04 P4 — Lease sweeper (`feat/phase04-engine-sweeper`)

- Added `internal/engine`: a sweeper that calls `SweepExpiredLeases` every `FLOWCORE_SWEEP_INTERVAL` (±20% jitter) in batches of `FLOWCORE_SWEEP_BATCH`, repeating within a tick while batches come back full. A sweep error is logged by reason only and retried on the next tick.
- `cmd/flowcore` starts the sweeper after it listens. Shutdown order: HTTP drains, the sweeper stops, then the store closes. An in-flight sweep is cancelled and rolls back; the next sweep recovers those leases.
- Unit tests with a fake store, integration tests for the loop and for two servers sweeping the same leases at once (each task recovered once), and a shutdown-order test.

### Phase 04 P3 — Worker HTTP API (`feat/phase04-worker-api`)

- Added `internal/api/workers.go`: `POST /v1/workers/claim`, `POST /v1/tasks/{task_id}/heartbeat|complete|fail`, `GET /v1/tasks/{task_id}/attempts`, behind a shared bearer token (`FLOWCORE_WORKER_TOKEN`, ADR-035). Routes are not registered without the token.
- Strict body decoding (128 KiB, JSON only), fixed error codes, and logs without tokens, payloads or results.
- Result, error code and error message are checked by the store only on a live lease, so a retried ack replays. `retryable` is required on fail. The handler keeps only the token digest and never logs or stores a request id or worker id equal to the token.
- `cmd/flowcore` loads the execution config at startup and rejects a bad worker token before listening.
- Unit tests with a fake store, an HTTP lifecycle test against PostgreSQL, and startup tests for the token.

### Phase 04 P2 — Store execution queries (`feat/phase04-store-execution`)

- Added `internal/store/postgres/execution.go`: `ClaimTasks`, `Heartbeat`, `CompleteTask`, `FailTask`, `SweepExpiredLeases`, `ListTaskAttempts`, with sentinels `ErrTaskNotFound`, `ErrLeaseLost`, `ErrAttemptAlreadyFinished`. Every execution transaction is `READ COMMITTED` with `SET LOCAL statement_timeout` equal to the query timeout.
- Claim reads each task type through `tasks_claim_idx` with its own `LIMIT` (`LATERAL`), so a claim no longer depends on backlog size (plan in `docs/DATABASE.md`).
- Acks: live lease applies the transition; expired-but-unswept lease is recovered and committed, then `lease_lost`; a finished token replays only for the same task and the same outcome class.
- Store integration and concurrency tests (`execution_integration_test.go`), including a mid-claim connection drop and a least-privilege runtime role. Not wired to HTTP yet (P3).

### Phase 04 P1 — Schema and execution configuration (`feat/phase04-schema-config`)

- Added migration `0002_execution_results.sql` (attempt heartbeat/lease/error columns, task `result`, failure-only and success-only constraints, all named and added `NOT VALID` so no validation scan runs under the migration lock).
- Added `internal/config/execution.go` (`FLOWCORE_LEASE_DURATION`, `FLOWCORE_HEARTBEAT_INTERVAL`, `FLOWCORE_RETRY_BACKOFF_BASE`, `FLOWCORE_RETRY_BACKOFF_CAP`, `FLOWCORE_SWEEP_INTERVAL`, `FLOWCORE_SWEEP_BATCH`, `FLOWCORE_CLAIM_MAX_BATCH`, `FLOWCORE_MAX_TASK_RESULT_BYTES`, `FLOWCORE_MAX_ERROR_MESSAGE_BYTES`, `FLOWCORE_WORKER_TOKEN`). Not wired into `cmd/flowcore` yet (P3/P4).
- Added `internal/domain/execution.go`: attempt outcomes, worker ID / error code / error message validation, full-jitter backoff with injectable RNG.
- ADR-005, 006, 008 and 014 Accepted; added ADR-035 (HTTP workers and shared worker token).
- Closed `CI-001` (`main` run `49073501754`).

### Phase 04 Stage 0 — Repair `main` and adopt the Phase 04 plan

- Moved Go toolchain to `1.27.5` (`go.mod`, CI) for the 2026-12-08 Go security release; pinned `govulncheck` to `v1.11.0` (`CI-001`).
- Rewrote `docs/STATUS.md` as the single status record (PRs #26–#28 merged 2026-12-13); corrected stale "pending push / open" statements in README, REQUIREMENTS, TEST_PLAN, TECHNICAL_DEBT, SECURITY_MODEL.
- Added `docs/phases/PHASE_04.md` (worker execution engine specification, owner decisions, implementation plan). No Phase 04 code yet.
- Recorded `CI-001` and `TEST-001` in `docs/DEFECTS.md`.

### Phase 03 — Durable job management (`feat/durable-job-management`)

- Added bounded resource and pagination limits configuration (`internal/config/limits.go`, `.env.example`) for `FLOWCORE_MAX_REQUEST_BODY_BYTES` (`16 MiB` default, `1024..64 MiB`), `FLOWCORE_MAX_TASKS_PER_JOB` (`5000` default, `1..10000`), `FLOWCORE_MAX_TASK_PAYLOAD_BYTES` (`65536`), `FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES` (`256`), `FLOWCORE_MAX_TASK_TYPE_BYTES` (`128`), `FLOWCORE_DEFAULT_PAGE_LIMIT` (`100`), and `FLOWCORE_MAX_PAGE_LIMIT` (`200` default, `1..1000`).
- Added `internal/domain` (`uuid.go`, `job.go`, `fingerprint.go`, `validate.go`) implementing canonical UUID parsing, RFC 9562 monotonic batch UUIDv7 generation, canonical JSON normalization (NUL-byte/invalid-UTF-8 rejection, `json.Number`, sorted keys), `EstimatePGJSONBTextBytes`, length-prefixed SHA-256 request fingerprinting, submission/query validation, `DeriveJobStatus` (including `partially_failed`), and `ComputeProgressPercent`.
- Added Phase 03 PostgreSQL store persistence (`internal/store/postgres/jobs.go`, `errors.go`) with `CreateJob` (`READ COMMITTED` tx + `ON CONFLICT (idempotency_key) DO NOTHING` + single-statement `unnest` task insert), `GetJobProgress` (single `LEFT JOIN` aggregate query), and `ListJobTasks` (5-status `UNION ALL Merge Append` keyset pagination over `tasks_job_status_idx`, excluding `payload` and `lease_token`).
- Added HTTP API (`internal/api/jobs.go`, `errors.go`, `cmd/flowcore/main.go`) mounting `POST /v1/jobs`, `GET /v1/jobs/{id}`, and `GET /v1/jobs/{id}/tasks` alongside `/health/live` and `/health/ready`, with `X-Request-Id` correlation, `415`/`413`/`400`/`404`/`409`/`500`/`503` structured JSON `APIErrorResponse` envelope, and sanitized `slog` request logging.
- Added `scripts/phase03-demo.sh`, `scripts/phase03-demo.ps1`, `scripts/phase03-ci-integration.sh`, `.github/workflows/ci.yml` Phase 03 step, Phase 03 unit/store/API/acceptance suites (`244` integration tests passing locally with `0` skips at `d3f6806`), `EXPLAIN (ANALYZE, BUFFERS)` verification, Section 11 persistence benchmarks (`docs/BENCHMARKS.md`), `ADR-027`..`ADR-034`, `P3-001`..`P3-003` defect records, and checkpoint documentation.

### Phase 02 — Database connectivity, schema verification, and readiness (`feat/database-connectivity`, PR #27 @ `4f84797`, CI `48034570204`)

- Added validated PostgreSQL pool and timeout configuration (`internal/config/db.go`) covering `FLOWCORE_DATABASE_URL` and 8 bounded `FLOWCORE_DB_*` parameters with structural credential redaction (`RedactDatabaseURL`, `LogValue`, `LogAttrs`, `json:"-"`).
- Added `internal/store/postgres` (`pgx/v5` `v5.13.0`, `puddle/v2` `v2.2.3`) with bounded `pgxpool`, Option B non-blocking pool construction (`New`), `Ping`, `WithQueryTimeout`/`WithHealthTimeout`, read-only `VerifySchema` (schema, tables, `has_schema_privilege`/`has_table_privilege`, and SHA-256 migration ledger check reusing `migrations.Expected()`), single-flight `CheckReadiness`, shutdown gating (`MarkShuttingDown`), and SQLSTATE `ClassifyError` with driver secret stripping.
- Wired `cmd/flowcore` and `internal/api/health.go` to live `Store.CheckReadiness` (`GET /health/live` -> `200 alive`; `GET /health/ready` -> `200 ready` or `503` with sanitized `reason` and `Cache-Control: no-store`), transition-only structured JSON logging, and ordered graceful shutdown (`MarkShuttingDown` -> `srv.Shutdown` -> `store.Close`).
- Added `.env.example` Phase 02 pool defaults, `scripts/phase02-demo.sh`, `scripts/phase02-demo.ps1`, `scripts/phase02-ci-integration.sh`, `.github/workflows/ci.yml` Phase 02 checks, unit tests, `DB-001`..`DB-023` integration/acceptance tests, Section 27 baseline benchmarks, 12 Phase 02 ADRs (`ADR-015`..`ADR-026`), and checkpoint documentation. Verified in GitHub Actions CI run `48034570204` (`verify (ubuntu-latest)`, `verify (windows-latest)`, `PostgreSQL integration`).

### Phase 01 — PostgreSQL schema & migrations (`feat/postgres-foundation`, PR #26 @ `665d1fa`, CI `47243796444`)

- Added `migrations/0001_execution.sql` (`flowcore.jobs`, `flowcore.tasks`, `flowcore.task_attempts`, state/attempt/payload/lease constraints, deferred `task_current_attempt_fk`, partial indexes).
- Added transactional `psql`-backed migration runner (`migrations/migrate.go`, `cmd/migrate`), `migrations.Expected()`, integration suite (`migrations/integration_test.go`), and isolated Compose CI (`scripts/postgres-integration.sh`).

### Phase 00 — Repository foundation (`main` @ `c58193e`)

- Initial HTTP scaffold, loopback listen-address configuration validation, health checks, development tooling, and engineering baseline.

No release or version tag has been published.
