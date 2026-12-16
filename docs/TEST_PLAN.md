# Test plan

## Testing rules

Use real PostgreSQL with isolated synthetic data. Assert independent database state (e.g., `pg_stat_activity`, `flowcore.schema_migrations`, `flowcore.jobs`, `flowcore.tasks`, `to_regnamespace`) rather than only HTTP status codes. Never mark skipped integration tests as passing (`scripts/phase02-ci-integration.sh` explicitly fails on any `--- SKIP:`). Report pass / fail / not run separately by scope.

---

## Phase 00 — Repository scaffold (Verified)

- `internal/config/config_test.go`: `TestListenAddrDefault`, `TestListenAddrValidation` (accepts `127.0.0.1:8080`, `[::1]:8080`; rejects `0.0.0.0:8080`, `[::]:8080`, `:8080`, `localhost:8080`, `192.168.1.5:8080`, port `0`, port `65536`, malformed).
- `internal/api/health_test.go`: `TestHealthNilChecker`, `TestUnavailableSurface` (`POST /health/live` -> `405`, `POST /v1/jobs` -> `404` on health-only `NewHandler`).
- Toolchain: `gofmt -l .`, `go vet ./...`, `go test ./...`, `go build ./...`.

## Phase 01 — PostgreSQL schema & migrations (Verified — PR #26, CI `47243796444`)

- Unit (`migrations/migrate_test.go`): `TestLoad`, `TestScript`, `TestValidate`, `TestExpected`.
- Integration (`migrations/integration_test.go`, `TestPostgresFoundation`):
  - Fresh migration, 4 tables & 4 indexes, concurrent migration serialization via `pg_advisory_xact_lock`.
  - Valid job/task/attempt insertion and constraint rejections (`23505`, `23503`, `23514`).
  - Transaction rollback, failed migration rollback, SHA-256 checksum drift rejection, idempotent re-run, missing database error.
  - Verified on PR #26 (`feat/postgres-foundation` @ `665d1fa`, CI run `47243796444`, `postgres:18.7`) and locally on Windows PG `18.6` (`0` skips).

## Phase 02 — Database connectivity, schema verification & readiness (Verified — PR #27, CI `48034570204`)

### Unit tests (no DB required)

- **`internal/config`** (`db_test.go`): `TestLoadDatabaseConfigDefaults`, `TestLoadDatabaseConfigFromOverridesAndBounds`, `TestLoadDatabaseConfigValidationRejections` (45 rejection subtests), `TestDatabaseConfigCredentialRedaction`.
- **`internal/store/postgres`** (`pool_test.go`, `health_test.go`, `schema_test.go`):
  - `TestNewPoolConfigurationAndOptionBStartup`, `TestNewValidationRejections`, `TestPingTimeoutOnStalledListener`, `TestTimeoutContextDerivation`, `TestSQLStateAndErrorClassification`, `TestClassifyErrorRedactsDriverCredentials`.
  - `TestShutdownStateAndGating`, `TestCheckReadinessSingleFlightCoalescing`, `TestCheckReadinessSequentialCallsNeverUseStaleCache`, `TestCheckReadinessCallerCancelDoesNotAbortSharedProbe`, `TestCheckReadinessSharedProbeBoundedByHealthTimeout`, `TestCheckReadinessPreExpiredContext`, `TestCheckReadinessClosedPortRedacted`.
  - `TestValidateLedger` (11 subtests), `TestVerifySchemaWithQuerier` (16 subtests), `TestVerifySchemaClosedStore`.
- **`internal/api`** (`health_test.go`): `TestHealthNilChecker`, `TestHealthLiveIgnoresDatabaseFailure`, `TestHealthReadyHealthyAndAllFailureReasons`, `TestHealthReadyNoCredentialOrRawErrorLeakage`, `TestHealthReadyCanceledContextAndConcurrency`, `TestHealthReadyLogsTransitionsWithoutFlooding`, `TestUnavailableSurface`.
- **`cmd/flowcore`** (`main_test.go`): `TestRunFailsFastOnInvalidConfigAndRedactsSecrets`, `TestRunOptionBStartupAndCleanShutdown`, `TestRunShutdownGatingAndDrainOrdering`, `TestRunShutdownTimeoutForcesCloseAndClosesStore`.

### Integration & acceptance matrix (`DB-001`..`DB-023`, `-tags=integration`)

Verified both in GitHub Actions CI (PR #27 @ `4f84797`, run `48034570204` across `verify (ubuntu-latest)`, `verify (windows-latest)`, and `PostgreSQL integration` on `postgres:18.7`) and locally on PostgreSQL `18.6` (`windows/amd64`, Go `1.27.4`, `FLOWCORE_INTEGRATION_TEST=1`):

| ID | Scenario | Test Function / Package | Result |
|---|---|---|---|
| `DB-001` | Live connect, `Ping`, `SELECT 1`, pool `TotalConns >= 1` | `TestDB001_LiveConnectAndSelectOne` (`internal/store/postgres`) | PASS |
| `DB-002` | `MinConns`/`MaxConns` bounds & `application_name='flowcore'` in `pg_stat_activity` | `TestDB002_PoolConfigAndApplicationName` (`internal/store/postgres`) | PASS |
| `DB-003` | Nonexistent DB -> `database_unavailable`, SQLSTATE `3D000`, non-retryable, secret redaction | `TestDB003_MissingDatabaseClassifiedAndRedacted` (`internal/store/postgres`) | PASS |
| `DB-004` | Bad auth credentials -> `database_permission_denied`, `28000`/`28P01`, secret redaction | `TestDB004_BadAuthCredentialsRedacted` (`internal/store/postgres`) | PASS |
| `DB-005` | Compiled binary fails fast on invalid config without binding HTTP or leaking secrets | `TestDB005_CompiledBinaryFailsFastOnInvalidConfigWithoutLeakingSecrets` (`cmd/flowcore`) | PASS |
| `DB-006` | Compiled binary Option B startup when PG unreachable: `/health/live=200`, `/health/ready=503 database_unavailable` | `TestDB006_DB020_CompiledBinaryUnreachableDBStartupAndCleanShutdown` (`cmd/flowcore`) | PASS |
| `DB-007` | Migrated schema passes `VerifySchema`, `CheckReadiness`, HTTP `/health/live=200` & `/health/ready=200` (`no-store`) | `TestDB007_MigratedSchemaVerifiesCleanly` (`postgres`), `TestDB007_HTTPHealthLiveAndReadyOnMigratedDB` (`api`) | PASS |
| `DB-008` | Missing schema, empty ledger, or dropped `tasks` table -> `schema_missing` (`503`) | `TestDB008_MissingSchemaAndEmptyLedger` (`postgres`), `TestDB008_HTTPHealthReadySchemaMissingOnUnmigratedDB` (`api`) | PASS |
| `DB-009` | Tampered checksum, wrong name, partial migration, or future version `9999` -> `schema_incompatible` | `TestDB009_SchemaIncompatibleLedgerMutations` (`postgres`) | PASS |
| `DB-010` | Compiled binary starts against unmigrated DB (`503 schema_missing`), `migrate` runs -> `/health/ready` transitions to `200 ready` | `TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step` (`cmd/flowcore`) | PASS |
| `DB-011` | Active TCP fault proxy cut -> `CheckReadiness` returns `database_unavailable` across 2 fault cycles | `TestDB011_DB012_ConnectionInterruptionAndRecovery` (`internal/store/postgres`) | PASS |
| `DB-012` | Proxy/PG restored -> readiness recovers automatically without recreating `Store` or restarting `flowcore` | `TestDB011_DB012_ConnectionInterruptionAndRecovery` (`postgres`), 16-step acceptance (`cmd/flowcore`) | PASS |
| `DB-013` | Caller `ctx` cancellation stops `SELECT pg_sleep(10)` promptly (`<1.5s`) and pool recovers | `TestDB013_CanceledContextStopsQueryPromptly` (`internal/store/postgres`) | PASS |
| `DB-014` | `WithQueryTimeout` (`150ms`) bounds `SELECT pg_sleep(5)` (`database_timeout`) and pool recovers (`MinConns=2` warmed) | `TestDB014_QueryTimeoutBoundsSlowQuery` (`internal/store/postgres`) | PASS |
| `DB-015` | Pool exhaustion (`MaxConns=2` held) bounds 3rd `Acquire` to `database_timeout` and recovers on rollback | `TestDB015_PoolExhaustionAndRecovery` (`internal/store/postgres`) | PASS |
| `DB-016` | 24 concurrent queries with `MaxConns=4` stay `<= 4` in `Stats` and `pg_stat_activity` | `TestDB016_PoolSizeBoundsInPgStatActivity` (`internal/store/postgres`) | PASS |
| `DB-017` | Restricted `NOSUPERUSER` role without schema/table grants -> `database_permission_denied` (`503`) & `42501` | `TestDB017_RestrictedRuntimeRolePermissionDenied` (`postgres`), `TestDB017_HTTPHealthReadyPermissionDeniedOnRestrictedRole` (`api`) | PASS |
| `DB-018` | Checksum mismatch + restricted role + secret DSN/token -> `503 schema_incompatible`, zero secret/SQL leakage | `TestDB018_HTTPHealthReadySchemaIncompatibleAndNoSecretLeakage` (`internal/api`) | PASS |
| `DB-019` | `MarkShuttingDown()` flips `/health/ready` to `503 shutting_down` while `/health/live` stays `200 alive`; clean exit `0` | `TestDB019_HTTPShutdownFlipsReadyWhileLiveStays200` (`api`), 16-step acceptance (`cmd/flowcore`) | PASS |
| `DB-020` | Graceful interrupt while PostgreSQL unreachable exits `0` cleanly without hang | `TestDB006_DB020_CompiledBinaryUnreachableDBStartupAndCleanShutdown` (`cmd/flowcore`) | PASS |
| `DB-021` | `pg_stat_activity` confirms `0` leftover `application_name='flowcore'` sessions after clean shutdown | `TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step` (`cmd/flowcore`) | PASS |
| `DB-022` | `VerifySchema` never auto-creates `flowcore` schema on empty DB, then verifies cleanly after `migrations.Apply` | `TestDB022_MigrationsApplyAndStoreVerifySchemaConsistency` (`internal/store/postgres`) | PASS |
| `DB-023` | 50 concurrent `GET /health/ready` requests with `MaxConns=5` return `50/50` `200 ready` with `pg_stat_activity <= 5` | `TestDB023_HTTPConcurrentHealthReadyBoundedConnections` (`internal/api`) | PASS |

---

## Phase 03 — Durable job management (PR #28, merged `cb4eec7`; PR CI `48322542180` passed)

### Unit tests (no DB required — all passing on `go test -count=1 ./...`)

- **`internal/config`** (`limits_test.go`): `TestLoadLimitsConfigDefaults`, `TestLoadLimitsConfigFromBoundaries`, `TestLoadLimitsConfigValidationRejections`, `TestLimitsConfigValidateDirectStruct`, `TestLimitsConfigLogAttrs`.
- **`internal/domain`** (`domain_test.go`): `TestUUIDParsingFormattingAndJSON`, `TestNewUUIDv4AndMonotonicUUIDv7`, `TestCanonicalizeJSON`, `TestEstimatePGJSONBTextBytes`, `TestRequestFingerprintDeterminismAndSensitivity`, `TestDeriveJobStatusAndProgress`, `TestNormalizeAndValidateSubmissionBoundaries`, `TestValidateTaskListQuery`.
- **`internal/store/postgres`** (`jobs_test.go`): `TestAppSentinelsDoNotMapToReadinessReasons`, `TestClassifyCreateJobError`, `TestStoreGuardsNilAndClosed`, `TestInFlightQueriesAllowedDuringMarkShuttingDownBeforeClose`, `TestCreateJobSubmissionValidationGuards`, `TestReadValidationGuards`, `TestBuildTaskBatchArrays`, `TestBuildTasksPageCursorSlicing`.
- **`internal/api`** (`jobs_test.go`): `TestServerPreservesHealthEndpoints`, `TestRequestIDHandling`, `TestPostJobsSuccessIdempotencyAndConflict`, `TestPostJobsContentTypeAndSizeChecks`, `TestPostJobsInvalidJSONAndValidationErrors`, `TestGetJobProgressAndMixedStates`, `TestListJobTasksPaginationAndSecurity`, `TestStoreErrorSanitizationAndNoSecretLeakage`.

### PostgreSQL, HTTP, concurrency, outage & boundary integration tests (`-tags=integration`)

Verified locally on `d3f6806` (`go test -tags=integration -p 1 -count=1 -v ./internal/store/postgres ./internal/api ./cmd/flowcore` -> **`244` PASS, `0` SKIP**, plus `go test -tags=integration -count=1 -v ./migrations` -> **PASS, `0` skips** on PostgreSQL `18.6` `windows/amd64`):

- **Store integration (`internal/store/postgres/jobs_integration_test.go`)**:
  - `TestPhase03_CreateJobAtomic100And1000Tasks`: atomic `100` & `1,000` task creation with independent `flowcore.jobs` / `flowcore.tasks` SQL assertions (`request_hash`, `attempt_count=0`, `max_attempts=3`, `next_run_at IS NOT NULL`, `lease_* IS NULL`).
  - `TestPhase03_CreateJobRollbackOnTaskBatchConstraintFailure`: duplicate task ID (`23505`), oversized JSONB (`23514`), invalid JSON cast (`22P02`) all roll back `flowcore.jobs` + `flowcore.tasks` with zero orphan rows and no secret leakage.
  - `TestPhase03_DatabaseOutageBeforeAndDuringCreateJobAndRecovery`: TCP fault proxy cut before `CreateJob` and mid-transaction (`LOCK TABLE flowcore.tasks IN EXCLUSIVE MODE` blocking `batchInsertTasksSQL` after `insertJobSQL`), verifying `0` orphan rows and automatic pool recovery.
  - `TestPhase03_ContextCancellationStopsCreateJobAndReadsCleanly`: pre-canceled and in-flight canceled contexts abort cleanly with zero orphan rows.
  - `TestPhase03_IdempotencyNormalizationAndConflict`: equivalent reordered JSON, whitespace, omitted `max_attempts`/`payload` replay vs differing payload/order/`max_attempts` `ErrIdempotencyConflict`.
  - `TestPhase03_ConcurrencyIdenticalConflictingAndIndependent`: `16_identical_concurrent` (`1` created + `15` deduplicated), `16_conflicting_concurrent` (`1` created + `15` `ErrIdempotencyConflict`), `20_independent_concurrent`.
  - `TestPhase03_GetJobProgressMixedStatesAndConstraints`: unknown job `ErrJobNotFound`, controlled SQL transitions exercising `queued`, `running` (all 5 states mixed, `50%`), `partially_failed` (`100%`), `succeeded` (`100%`), and `failed` (`100%`).
  - `TestPhase03_ListJobTasksPaginationAndStatusFilter`: `5` pages x `200` = `1,000` ascending UUIDs, filtered `status=succeeded` keyset pagination, empty `status=failed` returning `[]`, unknown job `ErrJobNotFound`.
  - `TestPhase03_ExplainAnalyzeQueryPlans`: captures `EXPLAIN (ANALYZE, BUFFERS)` for `CreateJob_unnest_1000`, `GetJobProgress_1000`, `ListJobTasks_unfiltered_page1`, `ListJobTasks_unfiltered_page2_cursor`, `ListJobTasks_filtered_queued_cursor`.
- **HTTP API integration (`internal/api/jobs_integration_test.go`)**:
  - `TestPhase03_HTTPJobsLifecyclePaginationAndIdempotency`: `100` & `1,000`-task `POST /v1/jobs` (`201` + `Location`), identical & reordered-key `200` replays, `409 idempotency_conflict`, `GET /v1/jobs/{id}` (`200` & `404`), `5`-page cursor pagination (`payload`/`lease_token` omission check), empty status filter `[]`.
  - `TestPhase03_HTTPConcurrencyBursts`: `16_identical_concurrent_http` (`1`x`201` + `15`x`200`) and `16_conflicting_concurrent_http` (`1`x`201` + `15`x`409`).
  - `TestPhase03_HTTPInputAndLimitBoundaries`: `415` media types, `413` exact `MaxRequestBodyBytes+1` (both `16 MiB+1` and `4096`/`4097`), `MaxTaskTypeBytes` (`128`/`129`), `MaxIdempotencyKeyBytes` (`256`/`257`), `MaxTaskPayloadBytes` (`65536`/`65537` PG `jsonb::text` boundary), `MaxTasksPerJob` (`5000`/`5001`), `MaxPageLimit` (`200`/`201`).
  - `TestPhase03_HTTPDatabaseOutageReturns503WithZeroRowsAndNoSecretLeakage`: restricted role + credentialed DSN + secret payload during TCP outage -> `503` with zero leaked secrets/SQL/payloads and clean recovery.

### 22-Step Compiled Binary + Real PostgreSQL Outage & Restart Persistence Verification

Verified via both `TestPhase03_CompiledBinary22StepAcceptance` (`cmd/flowcore/phase03_acceptance_test.go`) and live compiled `flowcore.exe` + real `pg_ctl stop -m fast` / `pg_ctl start` on PostgreSQL `18.6` (`windows/amd64`), plus reproducible CI/local scripts (`scripts/phase03-demo.sh`, `scripts/phase03-demo.ps1`, `scripts/phase03-ci-integration.sh`):

| Step / Check | Verified Outcome (Real `flowcore.exe` + PG `18.6`) |
|---|---|
| Steps 1–4: Build `flowcore`/`migrate`, migrate DB, Option B boot | `/health/live=200 alive`, `/health/ready=200 ready` |
| Steps 5–7: `POST /v1/jobs` (1,000 tasks), DB check, `GET /v1/jobs/{id}` | `201 Created`, `1` job + `1,000` queued tasks in PG, `GET` unknown `ffffffff-...` -> `404`, zero UUID `00000000-...` -> `400` |
| Steps 8–9: `GET /v1/jobs/{id}/tasks?limit=200` pagination | `5` pages, `1,000` unique strictly ascending UUIDv7 IDs |
| Steps 10–13: Identical & reordered replay, conflicting payload | Replays -> `200 deduplicated=true`; conflict -> `409 idempotency_conflict`; zero extra DB rows |
| Steps 14–15: 10-way concurrent duplicate `POST /v1/jobs` burst | `1`x`201` + `9`x`200`, single shared `job_id`, `1` job + `10` tasks in PG |
| Steps 16–17: Graceful stop & restart of `flowcore.exe` | `/health/ready=200`, `GET /v1/jobs/{id}` still returns `1,000` queued tasks |
| Steps 18–21: Real `pg_ctl stop` outage (`2.4145s`) & `pg_ctl start` recovery (`1.2421s`, probe `149.80ms`) | `/health/ready=503 database_unavailable`, `/health/live=200`, `POST=503`; post-recovery `GET=1,000` tasks & replay `200` with `2` total jobs |
| Step 22: Clean shutdown (`CTRL_BREAK_EVENT` / `SIGINT`) | Exit `0`, `0` leaked sessions in `pg_stat_activity` |

---

## Phase 04 — Execution engine & workers (P2–P6; M01 in PR CI)

### M01 crash-recovery acceptance (`scripts/phase04-m01.sh`, `test/m01`, build tag `m01`)

Compiled `cmd/flowcore` and two `cmd/worker` processes, 1,000 synthetic tasks in two jobs (80% `synthetic.effect`, 15% `synthetic.flaky`, 5% `synthetic.permanent_fail`), lease 5s. Mid-run: worker A is `SIGKILL`ed and restarted, worker B is `SIGSTOP`ed for 8s and resumed, `cmd/flowcore` is restarted. Each run uses a fresh database and is reconciled from SQL and the effect directory, not from the API alone:

- every task terminal; succeeded and failed counts and each type's end state match the plan;
- `attempt_count` equals the attempt rows; no attempt left `running`, never two at once per task;
- both worker IDs ran attempts; each worker has `lease_expired` attempts;
- each succeeded task has exactly one `succeeded` attempt, and no terminal task has zero attempts;
- attempts of one task never overlap in time (each starts at or after the previous one finished);
- flaky attempts 1–2 failed (retryable, or expired by a fault) and success came later; each permanent task has exactly one `permanent_failure` attempt;
- one effect per succeeded effect task, no extra or duplicate effects, and at least one effect task ran more than one attempt, so the check covers a retried handler (execution is at-least-once; the effect store is idempotent by task ID);
- `GET /v1/jobs/{id}` counts equal SQL;
- no lease token, worker token or payload text in any process log.

CI runs it three times in a row in the PostgreSQL job and uploads each run's JSON report as the `phase04-m01-reconciliation` artefact. A run that fails, skips or writes no report fails the job.

### Fault scenarios (docs/phases/PHASE_04.md §9)

| ID | Fault | Tests |
|----|-------|-------|
| F1 | Worker `SIGKILL` mid-handler | M01 (`SIGKILL'd worker's leases expired`); `TestPhase04SweepRecoversExpiredLeases`; `TestPhase04SweeperLoopRecoversExpiredLeases` |
| F2 | Worker `SIGSTOP` past its lease | M01 (`SIGSTOP'd worker's leases expired`, one effect per task); `TestPhase04LateAckRecoversThenLeaseLost`; `TestPhase04HeartbeatFencing`; `TestWorkerLeaseLostCancelsHandlerWithoutAck` |
| F3 | Ack committed, response lost | `TestPhase04CompleteReplayAndConflicts`; `TestWorkerRetriesAckAndAcceptsReplay` |
| F4 | API server restart under load | M01 (server restart mid-run, all tasks still finish and reconcile) |
| F5 | PostgreSQL outage during claim or ack | `TestPhase04ClaimOutageLeavesNoOrphanAttempt`; `TestPhase04AckOutageLeavesNoPartialTransition` |
| F6 | Permanent handler error | `TestPhase04FailRetryThenPermanent`; M01 (one `permanent_failure` per permanent task) |
| F7 | Retryable failures up to `max_attempts` | `TestPhase04RetryableOnLastAttemptFails`; `TestPhase04FailRetryThenPermanent`; M01 (flaky tasks) |
| F8 | Concurrent claim storm | `TestPhase04ConcurrentClaimersNoDoubleLease`; `TestPhase04ClaimLeasesEachTaskOnce`; `TestPhase04TwoSweepersRaceWithoutDoubleRecovery` |
| F9 | Clock skew between worker and server | `TestWorkerIgnoresServerClockSkew` (worker paces from durations, ±1h offset); lease deadlines are set from the database clock in `claimSQL`/`heartbeatSQL` |
| F10 | Unknown task type on a worker | type-filter assertions in `TestPhase04ClaimLeasesEachTaskOnce` |
| F11 | Oversized result | `TestWorkerConvertsResultTooLargeToPermanentFail`; `TestPhase04CompleteValidatesBodyOnLiveLease`; `TestWorkerRequestValidation` |
| F12 | Handler hangs, worker healthy | Known limit (§9), fixed by M02 timeouts; no test in P6 |

Benchmarks (P7) are **not run yet**.

## Phase 04 owner-machine evidence

The unmodified M01 script passed three times on the owner’s Intel Mac with fresh PostgreSQL 16.16 test databases. See the [dated checkpoint](checkpoints/2026-12-16-phase04-mac-evidence.md). PostgreSQL 18.7 CI is a separate gate. [P7 benchmark data](BENCHMARKS.md#phase-04-worker-execution-mac-baseline) does not replace functional or fault-injection results.
