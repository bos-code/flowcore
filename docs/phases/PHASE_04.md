# Phase 04 — Worker Execution Engine (specification, DRAFT)

> Status: **APPROVED PLAN — in progress.** Stage 0 merged (#29, `b3a5e2e`); P1 merged (#30, `1d2fac8`); P2 merged (#31, `1e58973`); P3 merged (#32, `ed436cc`); P4 merged (#33, `d19b4e0`); P5 merged (#34, `963e42c`); P6 merged (#35, `fe1690f`), including CI acceptance; owner Mac acceptance passed. P7 adds the benchmark and evidence to this branch; final hosted CI remains a release gate. Written 2026-12-13 against `main` @ `cb4eec7`; owner approved the Go 1.27.5 move (Stage 0) and delegated decisions D2–D9 to the recommendations recorded in §15 (2026-12-13).
> Only what `docs/STATUS.md` lists as merged has been built; nothing has been measured yet. Every number marked *target* is a proposal, not a result.
> This file is the source of truth for Phase 04. Change it in a PR before changing behaviour it specifies.

## 1. Objective

Turn FlowCore from "durable job intake" (Phase 03) into "durable job execution": independent worker processes claim queued tasks atomically, run registered Go handlers, heartbeat a database-clocked lease, and record outcomes and attempt history. Lost workers are recovered through lease expiry, retries are bounded, and stale workers are fenced out of FlowCore state.

Phase 04 closes milestone **M01** (ROADMAP.md): two independent workers, 1,000 synthetic tasks, retries, crash/restart recovery, stale-attempt rejection, and independent reconciliation of outcomes and idempotent effects.

Delivery guarantee: **at-least-once** execution. FlowCore never claims exactly-once. A handler can run more than once for one task (crash after side effect, lost acknowledgement, lease expiry while a stale worker still runs). Duplicate-free *effects* are the application's job, using the stable task ID as an idempotency key (RELIABILITY.md, ADR-003).

## 2. Scope

### In scope

| Req | Item |
|---|---|
| Stage 0 | Restore green CI on `main` and make status docs truthful (prerequisite, see §11) |
| FC-005 | Atomic batch claim with `FOR UPDATE SKIP LOCKED` |
| FC-006 | Handler registration and dispatch in a Go worker SDK |
| FC-007 | `cmd/worker`: independent processes with bounded concurrency |
| FC-008 | Persisted outcome per attempt; bounded result/error summary per task |
| FC-009 | Attempt history insert + read API |
| FC-010 | Bounded retries with capped exponential backoff and jitter |
| FC-011 | Lease + heartbeat on the database clock |
| FC-012 | Expired-lease recovery (sweeper inside `cmd/flowcore`) |
| FC-013 | Fencing token checks on heartbeat/complete/fail |
| FC-014 | Job progress driven by real transitions (already derived; now exercised) |
| FC-015 | Recovery of running tasks across server and worker restarts |
| FC-016 | Synthetic idempotent-effect handler + independent reconciliation |
| FC-017 | `task_id`, `worker_id`, `attempt` in logs |
| FC-018 | Worker concurrency caps, claim batch caps, result/error size caps |
| FC-019/020 | CI suites for all of the above; reproducible execution benchmarks |

### Out of scope (explicit)

- Cancellation and per-task execution timeouts beyond the lease (M02; EXECUTION_MODEL.md says they need separate semantics).
- Workflow dependencies / DAGs (M03), TypeScript SDK (M04), scheduling/cron (M05).
- Multi-tenant auth, rate limiting, non-loopback deployment (ADR-010 stays in force; the only auth added is the shared worker token, D3).
- Redis, Kafka, NATS, Kubernetes, any paid service. PostgreSQL remains the only infrastructure.
- Long-polling / `LISTEN/NOTIFY` wake-ups (deferred until a benchmark shows polling cost matters).
- Dashboard / UI. Study Pro integration (Phase 05+, see §14).

## 3. Verified starting point (facts this spec builds on)

- Schema `0001_execution.sql` already has: task states `queued|running|retry_wait|succeeded|failed`; `attempt_count <= max_attempts`; `lease_token`/`lease_expires_at` only while `running`; `next_run_at` only while `queued|retry_wait` and only if `attempt_count < max_attempts`; deferred composite FK `tasks(id, attempt_count, lease_token) -> task_attempts(task_id, attempt_number, token)`; unique partial index "one running attempt per task"; `tasks_claim_idx(task_type, next_run_at, id) WHERE status IN ('queued','retry_wait')`; `tasks_expired_lease_idx(lease_expires_at, id) WHERE status='running'`.
- The schema has **no columns** for a result, an error code/message, or a heartbeat time. FC-008 therefore needs migration `0002`.
- Runtime verification (`Store.VerifySchema`) already requires `SELECT, INSERT, UPDATE` on all three tables, which covers Phase 04 (no `DELETE` needed).
- HTTP server: loopback only, `WriteTimeout 10s` (rules out long-poll without a change), no auth.
- Phase 03 tests already hand-drive `running`/`retry_wait`/`succeeded`/`failed` rows through raw SQL (`jobs_integration_test.go` ~L800-950), proving the constraints accept the intended transitions.

## 4. Architecture

### 4.1 Process model

```
 Producer ──HTTP──▶ cmd/flowcore (API + lease sweeper) ──pgxpool──▶ PostgreSQL 18
                         ▲            ▲
                    HTTP │            │ HTTP
                  cmd/worker A   cmd/worker B      (independent OS processes, no DB credentials)
```

Decision D2: **workers talk to FlowCore over HTTP, never to PostgreSQL directly.**
Reasons: keeps DB credentials and connection count on the server only (MaxConns stays 10 regardless of worker count); makes the TypeScript worker in M04 a pure HTTP client; keeps one place for fencing logic; matches ADR-004 and the README diagram. Cost: one extra hop per claim/ack; acceptable at M01 scale and measured in §12.

### 4.2 Packages

| Package | Responsibility | New/changed |
|---|---|---|
| `migrations/0002_execution_results.sql` | Columns for results, errors, heartbeats (§6.1) | new |
| `internal/domain` | `Lease`, `ClaimedTask`, `AttemptOutcome`, `AttemptRecord`, `RetryPolicy`, backoff calc (pure, injectable RNG), validation of worker inputs | changed |
| `internal/config/execution.go` | `ExecutionConfig`: lease duration, heartbeat interval, backoff base/cap, sweeper interval/batch, claim batch max, result/error byte caps; fail-fast bounds like `LimitsConfig` | new |
| `internal/store/postgres/execution.go` | `ClaimTasks`, `HeartbeatTask`, `CompleteTask`, `FailTask`, `RecoverExpiredLeases`, `ListTaskAttempts` | new |
| `internal/engine` | Sweeper loop (ticker, jitter, shutdown-aware), retry policy application; no readiness hook in Phase 04 (TECHNICAL_DEBT #5 stays open, see §6.6) | new |
| `internal/api/workers.go` | Worker endpoints (§5), error mapping | new |
| `sdk/go/flowcore` (same module, ADR-001) | HTTP client, `Worker`, handler registry, heartbeat loop, graceful drain | new |
| `cmd/worker` | Binary wiring the SDK with synthetic handlers for tests/demos only | new |
| `internal/testkit/effects` (test-only) | Idempotent effect store used for reconciliation (FC-016) | new |

`cmd/worker` ships **synthetic handlers only** (`noop`, `sleep`, `flaky`, `permanent_fail`, `effect`). Real applications import `sdk/go/flowcore` and register their own handlers.

## 5. API contracts (all under `/v1`, JSON, same `APIErrorResponse` envelope and `X-Request-Id` as Phase 03)

### 5.1 `POST /v1/workers/claim`

Request:
```json
{ "worker_id": "worker-a-host1-pid4242", "task_types": ["synthetic.noop"], "max_tasks": 8 }
```
- `worker_id`: 1–128 bytes, safe text (same rules as `task_type`). Informational only; callers are authenticated by the shared worker token (D3), not by `worker_id`.
- `task_types`: 1–32 distinct valid task types.
- `max_tasks`: 1..`FLOWCORE_CLAIM_MAX_BATCH` (default 32, cap 256).

Response `200`:
```json
{ "lease_duration_ms": 30000, "heartbeat_interval_ms": 10000,
  "tasks": [ { "task_id": "…", "job_id": "…", "task_type": "synthetic.noop", "payload": {…},
               "attempt": 1, "max_attempts": 3, "lease_token": "…", "lease_expires_at": "RFC3339Nano" } ] }
```
Empty `tasks: []` when nothing is eligible (never `204`, so clients have one shape). `lease_token` is returned **only** here; it is never logged and never exposed by read APIs (ADR-034 stays true).

### 5.2 `POST /v1/tasks/{task_id}/heartbeat`
Request `{ "lease_token": "…" }` → `200 { "lease_expires_at": "…" }`.
`409 lease_lost` if the token is not the current one, the task is no longer `running`, or the lease already expired. The worker must then cancel the handler's context.

### 5.3 `POST /v1/tasks/{task_id}/complete`
Request `{ "lease_token": "…", "result": {…optional JSON, ≤ FLOWCORE_MAX_TASK_RESULT_BYTES (default 16384)} }` → `200 { "status": "succeeded", "attempt": n, "replayed": false }`.

### 5.4 `POST /v1/tasks/{task_id}/fail`
Request `{ "lease_token": "…", "retryable": true, "error_code": "upstream_timeout", "error_message": "…≤1024 bytes" }`
→ `200 { "status": "retry_wait" | "failed", "attempt": n, "next_run_at": "…|null", "replayed": false }`.

### 5.5 `GET /v1/tasks/{task_id}/attempts`
Requires the worker token (§10), because `error_message` is handler-written text that may hold sensitive details. Returns attempt history (number, worker_id, outcome, started/finished, heartbeat_at, error_code, error_message). Never returns tokens.

### 5.6 Acknowledgement idempotency (lost-response safety)
If `complete`/`fail` arrives with a token whose attempt **belongs to the same `task_id`** and is already finished **with the same outcome class**, the server returns the recorded outcome with `"replayed": true` and changes nothing. A different outcome for a finished attempt → `409 attempt_already_finished`. A token whose attempt belongs to another task → `409 lease_lost` (never a replay). This lets the SDK retry an ack after a network error without double-applying it (EXECUTION_MODEL.md).

### 5.7 Error codes added
`unauthorized` (401, missing or wrong worker token), `invalid_worker_id`, `invalid_task_types`, `invalid_lease_token`, `lease_lost` (409), `attempt_already_finished` (409), `task_not_found` (404), `result_too_large` (400), plus existing `database_unavailable`/`database_timeout`/`shutting_down` (503). Store fencing failures are application sentinels and never affect `/health/ready` (same rule as `ErrJobNotFound`).

## 6. Database

### 6.1 Migration `0002_execution_results.sql` (additive, nullable, no rewrite of existing rows)

```sql
ALTER TABLE flowcore.task_attempts
  ADD COLUMN heartbeat_at timestamptz CHECK (heartbeat_at IS NULL OR isfinite(heartbeat_at)),
  ADD COLUMN lease_expires_at timestamptz CHECK (lease_expires_at IS NULL OR isfinite(lease_expires_at)),
  ADD COLUMN error_code text CHECK (error_code IS NULL OR octet_length(error_code) BETWEEN 1 AND 64),
  ADD COLUMN error_message text CHECK (error_message IS NULL OR octet_length(error_message) <= 1024),
  ADD CONSTRAINT task_attempts_error_only_on_failure
    CHECK ((error_code IS NULL AND error_message IS NULL)
           OR outcome IN ('retryable_failure','permanent_failure','lease_expired')),
  ADD CONSTRAINT task_attempts_message_needs_code
    CHECK (error_message IS NULL OR error_code IS NOT NULL);
ALTER TABLE flowcore.tasks
  ADD COLUMN result jsonb CHECK (result IS NULL OR octet_length(result::text) <= 65536),
  ADD CONSTRAINT tasks_result_only_on_success CHECK (result IS NULL OR status = 'succeeded');
```
(The DB cap is the hard ceiling; the configurable API cap defaults lower.) `migrations.Expected()` and `VerifySchema` pick up `0002` automatically; a test must prove a server built with `0002` reports `schema_incompatible` against a DB that has only `0001`, and vice-versa (existing ledger rules).

No new index is needed for M01 scale; `tasks_claim_idx` and `tasks_expired_lease_idx` already exist. Revisit only with EXPLAIN evidence (§12).

### 6.2 Clock rule
All lease and retry times come from PostgreSQL (`clock_timestamp()` inside the statement that decides), never from the worker or API host clock (ADR-008). Workers only see durations.

### 6.3 Claim (one transaction, `READ COMMITTED`, bounded by `QueryTimeout`)

```sql
WITH picked AS (
  SELECT id FROM flowcore.tasks
  WHERE status IN ('queued','retry_wait')
    AND task_type = ANY($1::text[])
    AND next_run_at <= clock_timestamp()
  ORDER BY next_run_at, id
  LIMIT $2
  FOR UPDATE SKIP LOCKED
), att AS (
  INSERT INTO flowcore.task_attempts (task_id, attempt_number, token, worker_id, lease_expires_at)
  SELECT t.id, t.attempt_count + 1, gen_random_uuid(), $3, clock_timestamp() + $4::interval
  FROM flowcore.tasks t JOIN picked p ON p.id = t.id
  RETURNING task_id, attempt_number, token, lease_expires_at
)
UPDATE flowcore.tasks t
SET status = 'running', attempt_count = att.attempt_number, lease_token = att.token,
    lease_expires_at = att.lease_expires_at, next_run_at = NULL
FROM att WHERE t.id = att.task_id
RETURNING t.id, t.job_id, t.task_type, t.payload, t.attempt_count, t.max_attempts, t.lease_token, t.lease_expires_at;
```
Guarantees: a task is held by at most one live attempt (row lock + `task_attempts_one_running_idx` + deferred composite FK checked at commit); attempt number = new `attempt_count`; nothing is acknowledged to the worker before `COMMIT` returns. *Must be verified* with EXPLAIN that the CTE uses `tasks_claim_idx`; with several task types the planner may use a bitmap scan + sort, which is acceptable at M01 scale and must be recorded.

Note: `next_run_at <= clock_timestamp()` in a `READ COMMITTED` CTE is evaluated per row; this is intended (wall time), not a snapshot bug.

### 6.4 Heartbeat
```sql
UPDATE flowcore.tasks t SET lease_expires_at = clock_timestamp() + $3::interval
WHERE t.id = $1 AND t.status = 'running' AND t.lease_token = $2 AND t.lease_expires_at > clock_timestamp()
RETURNING t.attempt_count, t.lease_expires_at;
-- same tx: UPDATE task_attempts SET heartbeat_at = clock_timestamp(), lease_expires_at = <new> WHERE token = $2
```
Zero rows → `lease_lost`.

### 6.5 Complete / Fail (one transaction each)
1. `SELECT … FROM flowcore.tasks WHERE id=$1 FOR UPDATE`.
2. If `status='running' AND lease_token=$2 AND lease_expires_at > clock_timestamp()`: apply the transition below and update the matching `task_attempts` row (`outcome`, `finished_at`, error fields).
3. Else look up `task_attempts WHERE token=$2 AND task_id=$1` (a token from another task never replays): finished with same outcome class → replay (`replayed: true`, no writes); otherwise `lease_lost` / `attempt_already_finished`.
4. If the lease is expired but not yet swept, the same transaction performs the expiry transition (§7, "lease expired") and **commits it**, then the store returns `lease_lost`. The store must not use a deferred rollback on this path (commit first, return the sentinel after), so late acks never leave a dead lease behind. The stale worker's result is discarded.

Transitions: `complete` → `succeeded`, `finished_at`, `result`, clear lease. `fail retryable` with attempts left → `retry_wait`, `next_run_at = clock_timestamp() + backoff`, clear lease. `fail` non-retryable, or retryable with `attempt_count = max_attempts` → `failed`, `finished_at`, clear lease. Backoff delay is computed in Go (`domain.Backoff(attempt, policy, rng)`) and passed as an interval so tests can inject a deterministic RNG.

### 6.6 Expired-lease sweeper (`internal/engine`, runs in every `cmd/flowcore`)
Every `FLOWCORE_SWEEP_INTERVAL` (default 5s ± 20% jitter), batches of `FLOWCORE_SWEEP_BATCH` (default 500):
```sql
SELECT id FROM flowcore.tasks WHERE status='running' AND lease_expires_at < clock_timestamp()
ORDER BY lease_expires_at, id LIMIT $1 FOR UPDATE SKIP LOCKED
```
then for each: attempt → `lease_expired` (`finished_at`, `error_code='lease_expired'`); task → `retry_wait` (with backoff) or `failed` if exhausted. `SKIP LOCKED` makes several API servers safe without leader election. Sweeper stops before `store.Close()` in the ordered shutdown, and a sweep failure never crashes the server (logged, retried next tick). Readiness is **not** tied to the sweeper in Phase 04 (D-note: TECHNICAL_DEBT #5 stays open with a written reason).

### 6.7 Timeouts
Add `SET LOCAL statement_timeout` (= `QueryTimeout`) inside claim/ack/sweep transactions so a stuck statement is cancelled server-side as well as by the Go context (TECHNICAL_DEBT #1).

## 7. State machine and guarantees

| From | Event | Guard | To |
|---|---|---|---|
| queued / retry_wait | claim | `next_run_at <= now`, type matches | running (attempt n+1, new token) |
| running | heartbeat | token current, lease unexpired | running (lease extended) |
| running | complete | token current, lease unexpired | succeeded |
| running | fail retryable | token current, lease unexpired, n < max | retry_wait (`next_run_at = now + backoff`) |
| running | fail retryable at n = max, or fail permanent | token current, lease unexpired | failed |
| running | lease expired (sweeper or late ack) | `lease_expires_at < now` | retry_wait if n < max, else failed |
| succeeded / failed | anything | — | unchanged (terminal) |

Guarantees Phase 04 must prove: (G1) no task is `running` under two live attempts; (G2) every terminal task has exactly `attempt_count` attempt rows and exactly one non-`running` final outcome per attempt; (G3) `attempt_count <= max_attempts` always (DB-enforced); (G4) a stale token can never change task state; (G5) no ack is returned before commit; (G6) every task eventually reaches a terminal state if at least one worker for its type keeps running, the DB is available, **and handlers return** (liveness, bounded by `max_attempts × (lease + backoff cap)` plus handler run time). A handler that hangs while its worker stays healthy keeps heartbeating and holds its lease and slot indefinitely; Phase 04 does not bound that (per-task timeouts are M02, D8), and F12 records it.
Not guaranteed: that a handler runs once; that a stale worker stops its external side effects (fencing protects FlowCore state only, RELIABILITY.md).

## 8. Go SDK and worker lifecycle

```go
w := flowcore.NewWorker(flowcore.WorkerConfig{BaseURL: "http://127.0.0.1:8080", WorkerID: id, Concurrency: 8})
w.Handle("synthetic.noop", func(ctx context.Context, t flowcore.Task) (json.RawMessage, error) { return nil, nil })
err := w.Run(ctx) // returns after graceful drain
```
- Errors: plain `error` = retryable; `flowcore.Permanent(err)` = non-retryable; handler panic = recovered, reported as retryable with `error_code="handler_panic"`.
- Claim loop claims only up to free slots (`Concurrency - inFlight`), so a worker never holds more leases than it can run. Empty claim → sleep with jittered backoff (100ms → 2s cap, *target*).
- Per task: one heartbeat goroutine every `heartbeat_interval_ms` from the claim response; on `lease_lost` it cancels the handler context and discards the result (no ack).
- Ack retry: complete/fail retried with backoff on network/5xx errors until the lease would have expired; relies on §5.6 replay.
- Shutdown (SIGINT/SIGTERM): stop claiming → keep heartbeating in-flight tasks → wait up to `DrainTimeout` (default 25s, below lease) → on timeout cancel handlers and report `fail retryable error_code="worker_shutdown"`; anything not acked is recovered by lease expiry.
- `worker_id` default: `<hostname>-<pid>-<random>`; informational (logs, attempt history).
- Logging: `task_id`, `job_id`, `attempt`, `worker_id`, `outcome`, `duration_ms`; never payloads, results, or tokens.

## 9. Failure scenarios and expected behaviour

| # | Scenario | Expected |
|---|---|---|
| F1 | Worker killed (`SIGKILL`) mid-handler | Lease expires; sweeper moves task to retry_wait/failed; another worker re-runs it; attempt marked `lease_expired` |
| F2 | Worker paused (`SIGSTOP`) past lease, then resumed | Its heartbeat/ack gets `409 lease_lost`; if the sweeper has not run yet, that ack request commits the expiry transition (§6.5 step 4), otherwise nothing changes; the stale worker's result never applies; effect store may show a duplicate *attempt* but not a duplicate *effect* (handler uses task_id idempotency) |
| F3 | Ack committed but response lost | SDK retries; server replays recorded outcome (`replayed: true`); no double transition |
| F4 | API server restart during load | Workers see connection errors, back off, resume; in-flight leases either heartbeat successfully after restart or expire and are recovered |
| F5 | PostgreSQL outage during claim/ack | 503 `database_unavailable`; no partial attempt rows (single tx); recovery after DB returns |
| F6 | Handler returns permanent error | Task `failed` after 1 attempt regardless of `max_attempts` |
| F7 | Handler always retryable-fails | Exactly `max_attempts` attempts, then `failed`; spacing ≥ backoff |
| F8 | Concurrent claim storm (many goroutines/processes) | No task claimed twice concurrently (G1); no deadlocks (`40P01` count = 0) |
| F9 | Clock skew on worker host | No effect: all deadlines from DB clock |
| F10 | Unknown task type on a worker | Never claimed by that worker (claim filters by registered types) |
| F11 | Oversized result / error | `400 result_too_large`; task stays running; SDK converts to `fail permanent error_code="result_too_large"` |
| F12 | Handler hangs, worker healthy | Known limit: heartbeat keeps the lease, task stays `running`, slot stays busy. Documented, tested to show the behaviour, fixed by M02 timeouts (D8) |

## 10. Security

- Loopback-only listener stays (ADR-010). Decision D3: worker endpoints (`/v1/workers/*`, `POST /v1/tasks/*`) require `Authorization: Bearer <FLOWCORE_WORKER_TOKEN>`. The token is required configuration when worker endpoints are enabled, must be ≥32 bytes, is compared in constant time (`crypto/subtle`), is never logged (redacted like the DSN), and a missing/invalid token returns `401 unauthorized` before any database access. Job submission and the Phase 03 read endpoints keep their Phase 03 behaviour (no auth) in Phase 04. `GET /v1/tasks/{id}/attempts` is new and requires the worker token, because it returns handler-written `error_message` text.
- Lease tokens are bearer capabilities: returned only by claim, never logged, never in read APIs, compared exactly in SQL.
- Payloads and results never logged; result/error sizes bounded in API, domain, and DB.
- Worker concurrency and claim batch capped server-side and client-side; HTTP body cap applies to ack endpoints (default far below 16 MiB, e.g. 128 KiB *target*).
- No new privileges: `SELECT, INSERT, UPDATE` already verified at readiness; least-privilege role tests extended to new statements.
- Handlers are trusted application code, not sandboxed (GOALS.md non-goal: arbitrary untrusted code).

## 11. Implementation stages

| Stage | Content | Depends on | Exit evidence |
|---|---|---|---|
| **0. Repair main** | Bump `go.mod` + CI to Go **1.27.5** (security release of 2026-12-08); re-run CI; pin `govulncheck` to a version instead of `@latest`; update STATUS/README/REQUIREMENTS/TECHNICAL_DEBT/CHANGELOG to "PRs #26–#28 merged 2026-12-13"; record defect `CI-001`; close or update issues FC-003/FC-004 | D1 | Green `main` run URL with all three jobs |
| 1. Schema + domain + config | `0002`, `ExecutionConfig`, domain types, backoff (pure) | 0 | Unit tests; migration integration test; ledger compatibility test |
| 2. Store execution SQL | §6.3–6.6 + `ListTaskAttempts` | 1 | Integration + concurrency tests (§12.2–12.3), EXPLAIN plans |
| 3. HTTP worker API | §5 | 2 | API unit + integration tests, error mapping table test |
| 4. Engine sweeper + shutdown | §6.6, ordered shutdown, logging | 2 | Sweeper integration tests, shutdown test |
| 5. Go SDK + `cmd/worker` | §8 | 3 | SDK unit tests against `httptest` fake; worker integration tests |
| 6. M01 acceptance + fault injection | §12.4–12.5, CI job (Linux) | 4, 5 | CI run URL; reconciliation report artefact |
| 7. Benchmarks + docs | §12.6, ADR-035+, checkpoint, STATUS/REQUIREMENTS | 6 | `docs/BENCHMARKS.md` Phase 04 section with environment + raw output |

One PR per stage (or 0 separate, 1–2 together), each green before the next, following the repo's existing branch/checkpoint discipline.

## 12. Test plan

### 12.1 Unit
Backoff bounds and jitter distribution (deterministic RNG); config bounds; validation of claim/ack bodies; SDK: handler registry, permanent vs retryable, panic recovery, heartbeat cancel on `lease_lost`, ack retry + replay handling, drain timeout.

### 12.2 Store integration (real PostgreSQL, zero skips)
Each transition in §7 incl. guards; stale token on heartbeat/complete/fail; replayed ack; a finished token from task A sent to task B returns `lease_lost`, not a replay; expired lease on late ack is committed as recovered after `lease_lost` is returned; `error_message` rejected by the DB on running/succeeded attempts; `GET /v1/tasks/{id}/attempts` returns 401 without the worker token; exhausted retries; permanent failure; `next_run_at` not yet reached is not claimed; type filter; `max_tasks` honoured; DB outage mid-transaction leaves no orphan attempt; least-privilege role can run all statements.

### 12.3 Concurrency
- 16 goroutines × 1,000 tasks claiming concurrently: each task claimed exactly once per attempt; `count(*) FROM task_attempts WHERE outcome='running'` per task ≤ 1 at every sample.
- Sweeper racing late acks and heartbeats: invariants G1–G4 hold; zero `40P01`.
- Two `cmd/flowcore` instances sweeping concurrently: no double recovery.
- Run under `-race`.

### 12.4 M01 functional acceptance (end-to-end, compiled binaries, Linux CI)
1. Start PostgreSQL, migrate, start `cmd/flowcore`.
2. Submit 1,000 synthetic tasks across ≥2 jobs: mix of `effect` (idempotent effect, ~80%), `flaky` (fails retryable on attempt 1–2 by deterministic rule, ~15%), `permanent_fail` (~5%).
3. Start **two independent `cmd/worker` processes** (separate PIDs, separate worker IDs).
4. Mid-run: `SIGKILL` worker A once and restart it; `SIGSTOP` worker B past one lease then `SIGCONT`; restart `cmd/flowcore` once.
5. Wait until all jobs are terminal (bounded wait derived from G6).
6. **Independent reconciliation** (SQL + effect store, not the API): every task terminal; succeeded/failed counts equal the deterministic expectation; `attempt_count` = number of attempt rows per task; no task has two `running` attempts; both worker IDs appear in `task_attempts`; at least one `lease_expired` attempt exists; each succeeded `effect` task has exactly one effect row (duplicate attempts allowed, duplicate effects not); `GET /v1/jobs/{id}` counts match SQL.
7. Publish the reconciliation output as a CI artefact. A step that did not run is a failure, not a skip.

### 12.5 Fault injection
F1–F11 from §9 as named tests. `SIGSTOP`/`SIGKILL` tests are Linux-only; Windows CI keeps unit + compile coverage (state this in TEST_PLAN.md rather than skipping silently).

### 12.6 Benchmarks (reproducible, recorded with environment)
- `ClaimTasks` latency (batch 1/8/32) on an idle table and on 50,000 queued rows; EXPLAIN (ANALYZE, BUFFERS) for claim, ack, sweep.
- End-to-end throughput: 100 / 1,000 / 10,000 `noop` tasks, 1 and 2 workers, concurrency 1/8/32; report tasks/s completed, p50/p95/p99 claim→ack latency, server RSS, DB connections used, HTTP requests per task.
- Heartbeat overhead at 2 workers × 32 concurrency.
- Script: `scripts/phase04-bench.sh` writes raw `go test -bench` output + environment block. No number goes into docs without the raw output beside it.

## 13. Acceptance criteria (Phase 04 is done only when all hold, with run URLs)

1. `main` CI green on ubuntu + windows verify jobs and the PostgreSQL job, at the merge commit of each Phase 04 PR.
2. §12.2–12.5 pass with zero skips on Linux CI; unit + race pass on both OSes.
3. M01 run (§12.4) passes in CI at least 3 consecutive times without retries, and once locally on the owner's machine.
4. Invariants G1–G5 asserted by tests; G6 asserted within the computed bound.
5. No `lease_token`, payload, or result appears in any log line (log-scan test).
6. Benchmarks in §12.6 recorded with raw output. *Proposed performance gate (D7):* 1,000 `noop` tasks with 2 workers × concurrency 8 complete in ≤ 60 s on the owner's i5-6200U machine; claim p95 ≤ 50 ms at 50,000 queued rows. These are targets to confirm, not measurements.
7. REQUIREMENTS.md rows FC-005..FC-016 updated to Implemented with evidence links; STATUS.md, ARCHITECTURE.md, API.md, DATABASE.md, TEST_PLAN.md, SECURITY_MODEL.md, DECISIONS.md (ADR-005/006/008 move to Accepted, ADR-014 records chosen defaults), checkpoint file added.

## 14. Study Pro readiness (why this order)
The bulk question import needs exactly what Phase 04 delivers: durable batches, retries, recovery after crash, and per-row outcome. Phase 04 deliberately keeps results small (Study Pro owns its rows and writes, GOALS.md/ADR-009) and keys effects on stable IDs, matching STUDY_PRO_PILOT.md. Baseline reproduction of the current Study Pro import failure stays a separate Phase 05 task.

## 15. Owner decisions (recorded 2026-12-13)

The owner approved D1 explicitly and delegated D2–D9 to the recommendations below. Revisiting any of them needs an ADR update.

| ID | Decision | Outcome |
|---|---|---|
| D1 | Stage 0 first: Go 1.27.5, pinned govulncheck, status-doc correction | **Approved by owner** |
| D2 | Worker transport | HTTP only; workers hold no database credentials |
| D3 | Worker endpoint auth | Single shared `FLOWCORE_WORKER_TOKEN` bearer token (§10) |
| D4 | Ack after lease expiry | Rejected with `409 lease_lost`; the same transaction recovers the task and commits before returning (§6.5 step 4) |
| D5 | Results | Small JSON result (API cap 16 KiB, DB cap 64 KiB) plus per-attempt error code/message only; application owns all other output |
| D6 | Defaults | Lease 30 s, heartbeat 10 s, 3 attempts, backoff base 1 s with full jitter capped at 60 s, sweep every 5 s; all configurable, revisited with Stage 7 data |
| D7 | Performance gate | Targets in §13 item 6, treated as targets until measured |
| D8 | Cancellation and per-task timeouts | Out of Phase 04 (M02) |
| D9 | License | Apache-2.0 recommended; owner to confirm before any public release. Not blocking Phase 04 |

These move ADR-005 (independent workers), ADR-006 (SKIP LOCKED claims) and ADR-008 (DB lease clock and fencing) from Proposed to Accepted, and ADR-014 (retry/timeout defaults) to the D6 values. The ADR text is updated in Stage 1.

## 16. Implementation plan

Rules for every PR: branch from current `main`; one stage per PR unless stated; CI green on the PR **and** on `main` after merge before the next PR starts; docs (`STATUS.md`, `REQUIREMENTS.md`, `TEST_PLAN.md`, `DEFECTS.md`) updated in the same PR as the behaviour; no test skipped to get green; nothing merged without owner approval.

| PR | Stage | Branch | Contents | Depends on | Done when |
|---|---|---|---|---|---|
| P0 | 0 | `chore/stage0-go-1.27.5` | Go 1.27.5, govulncheck `v1.11.0`, STATUS/README/REQUIREMENTS/DEFECTS truth-up, this spec | — | PR CI green; after merge `main` CI green and its run ID recorded in STATUS.md (closes `CI-001`) |
| P1 | 1 | `feat/phase04-schema-config` | `0002_execution_results.sql`; `internal/config/execution.go` (+ `.env.example`); domain types, backoff with injectable RNG; ADR-005/006/008/014 → Accepted, ADR-035 (HTTP workers + token) | P0 | Unit tests; migration integration + ledger compatibility tests (0001-only DB → `schema_incompatible`) |
| P2 | 2 | `feat/phase04-store-execution` | `internal/store/postgres/execution.go`: claim, heartbeat, complete, fail, sweep batch, attempt listing; `SET LOCAL statement_timeout` | P1 | §12.2 + §12.3 pass with `-race`, zero skips; EXPLAIN plans recorded in DATABASE.md |
| P3 | 3 | `feat/phase04-worker-api` | `internal/api/workers.go`, token middleware, error mapping, body caps, log redaction test | P2 | API unit + integration tests; 401/409 mapping table test; log-scan test for tokens/payloads |
| P4 | 4 | `feat/phase04-engine-sweeper` | `internal/engine` sweeper wired into `cmd/flowcore` ordered shutdown | P2 (can run in parallel with P3; merge after P3) | Sweeper integration tests incl. two sweepers racing; shutdown ordering test |
| P5 | 5 | `feat/phase04-go-sdk-worker` | `sdk/go/flowcore` (client, registry, heartbeats, ack retry, drain) and `cmd/worker` with synthetic handlers | P3, P4 | SDK unit tests against `httptest`; worker integration test against real server |
| P6 | 6 | `test/phase04-m01-acceptance` | `scripts/phase04-m01.sh`, fault tests F1–F11, CI job step, reconciliation artefact | P5 | M01 passes 3 consecutive CI runs; once on owner's machine |
| P7 | 7 | `docs/phase04-benchmarks` | `scripts/phase04-bench.sh`, BENCHMARKS.md Phase 04 section, checkpoint, ROADMAP dates revised from evidence | P6 | Raw benchmark output committed beside numbers; REQUIREMENTS FC-005..FC-016 marked with evidence |

Critical path: P0 → P1 → P2 → P3 → P5 → P6 → P7 (P4 alongside P3). The highest-risk work is P2 (claim/fencing SQL under concurrency), which is why it lands and is proven before any HTTP or SDK code depends on it.

Open items carried into the plan: Dependabot PRs #24/#25 are rebased or closed after P0; merged feature branches can be deleted; issues FC-001…FC-021 are reconciled against REQUIREMENTS.md in P0 follow-up by the owner (closing issues is the owner's call).
