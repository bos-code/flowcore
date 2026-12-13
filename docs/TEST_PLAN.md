# Test plan

## Testing rules

Use real PostgreSQL with isolated synthetic data. Assert independent database state (e.g., `pg_stat_activity`, `flowcore.schema_migrations`, `to_regnamespace`) rather than only HTTP status codes. Never mark skipped integration tests as passing (`scripts/phase02-ci-integration.sh` explicitly fails on any `--- SKIP:`). Report pass / fail / not run separately by scope.

---

## Phase 00 — Repository scaffold (Verified)

- `internal/config/config_test.go`: `TestListenAddrDefault`, `TestListenAddrValidation` (accepts `127.0.0.1:8080`, `[::1]:8080`; rejects `0.0.0.0:8080`, `[::]:8080`, `:8080`, `localhost:8080`, `192.168.1.5:8080`, port `0`, port `65536`, malformed).
- `internal/api/health_test.go`: `TestHealthNilChecker`, `TestUnavailableSurface` (`POST /health/live` -> `405`, `POST /v1/jobs` -> `404`).
- Toolchain: `gofmt -l .`, `go vet ./...`, `go test ./...`, `go build ./...`.

## Phase 01 — PostgreSQL schema & migrations (Verified)

- Unit (`migrations/migrate_test.go`): `TestLoad`, `TestScript`, `TestValidate`, `TestExpected`.
- Integration (`migrations/integration_test.go`, `TestPostgresFoundation`):
  - Fresh migration, 4 tables & 4 indexes, concurrent migration serialization via `pg_advisory_xact_lock`.
  - Valid job/task/attempt insertion and constraint rejections (`23505`, `23503`, `23514`).
  - Transaction rollback, failed migration rollback, SHA-256 checksum drift rejection, idempotent re-run, missing database error.
  - Verified on PR #26 (`feat/postgres-foundation` @ `665d1fa`) in GitHub Actions (`postgres:18.7`) and locally on Windows PG `18.6` (`scripts/postgres-integration.sh` restart + `1|1|1|1` preservation).

## Phase 02 — Database connectivity, schema verification & readiness (`feat/database-connectivity`)

### Unit tests (no DB required — all passing on `go test ./...`)

- **`internal/config`** (`db_test.go`): `TestLoadDatabaseConfigDefaults`, `TestLoadDatabaseConfigFromOverridesAndBounds`, `TestLoadDatabaseConfigValidationRejections` (45 rejection subtests), `TestDatabaseConfigCredentialRedaction`.
- **`internal/store/postgres`** (`pool_test.go`, `health_test.go`, `schema_test.go`):
  - `TestNewPoolConfigurationAndOptionBStartup`, `TestNewValidationRejections`, `TestPingTimeoutOnStalledListener`, `TestTimeoutContextDerivation`, `TestSQLStateAndErrorClassification`, `TestClassifyErrorRedactsDriverCredentials`.
  - `TestShutdownStateAndGating`, `TestCheckReadinessSingleFlightCoalescing`, `TestCheckReadinessSequentialCallsNeverUseStaleCache`, `TestCheckReadinessCallerCancelDoesNotAbortSharedProbe`, `TestCheckReadinessSharedProbeBoundedByHealthTimeout`, `TestCheckReadinessPreExpiredContext`, `TestCheckReadinessClosedPortRedacted`.
  - `TestValidateLedger` (11 subtests), `TestVerifySchemaWithQuerier` (16 subtests), `TestVerifySchemaClosedStore`.
- **`internal/api`** (`health_test.go`): `TestHealthNilChecker`, `TestHealthLiveIgnoresDatabaseFailure`, `TestHealthReadyHealthyAndAllFailureReasons` (all 6 reasons + unknown fallback), `TestHealthReadyNoCredentialOrRawErrorLeakage`, `TestHealthReadyCanceledContextAndConcurrency`, `TestHealthReadyLogsTransitionsWithoutFlooding`, `TestUnavailableSurface`.
- **`cmd/flowcore`** (`main_test.go`): `TestRunFailsFastOnInvalidConfigAndRedactsSecrets`, `TestRunOptionBStartupAndCleanShutdown`, `TestRunShutdownGatingAndDrainOrdering`, `TestRunShutdownTimeoutForcesCloseAndClosesStore`.

### Integration & acceptance matrix (`DB-001`..`DB-023`, `-tags=integration`)

Verified locally on `feat/database-connectivity` against real PostgreSQL `18.6` (`windows/amd64`, Go `1.27.4`, `FLOWCORE_INTEGRATION_TEST=1`, isolated temporary databases per test):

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
| `DB-014` | `WithQueryTimeout` (`150ms`) bounds `SELECT pg_sleep(5)` (`database_timeout`) and pool recovers | `TestDB014_QueryTimeoutBoundsSlowQuery` (`internal/store/postgres`) | PASS |
| `DB-015` | Pool exhaustion (`MaxConns=2` held) bounds 3rd `Acquire` to `database_timeout` and recovers on rollback | `TestDB015_PoolExhaustionAndRecovery` (`internal/store/postgres`) | PASS |
| `DB-016` | 24 concurrent queries with `MaxConns=4` stay `<= 4` in `Stats` and `pg_stat_activity` | `TestDB016_PoolSizeBoundsInPgStatActivity` (`internal/store/postgres`) | PASS |
| `DB-017` | Restricted `NOSUPERUSER` role without schema/table grants -> `database_permission_denied` (`503`) & `42501` | `TestDB017_RestrictedRuntimeRolePermissionDenied` (`postgres`), `TestDB017_HTTPHealthReadyPermissionDeniedOnRestrictedRole` (`api`) | PASS |
| `DB-018` | Checksum mismatch + restricted role + secret DSN/token -> `503 schema_incompatible`, zero secret/SQL leakage | `TestDB018_HTTPHealthReadySchemaIncompatibleAndNoSecretLeakage` (`internal/api`) | PASS |
| `DB-019` | `MarkShuttingDown()` flips `/health/ready` to `503 shutting_down` while `/health/live` stays `200 alive`; clean exit `0` | `TestDB019_HTTPShutdownFlipsReadyWhileLiveStays200` (`api`), 16-step acceptance (`cmd/flowcore`) | PASS |
| `DB-020` | Graceful interrupt while PostgreSQL unreachable exits `0` cleanly without hang | `TestDB006_DB020_CompiledBinaryUnreachableDBStartupAndCleanShutdown` (`cmd/flowcore`) | PASS |
| `DB-021` | `pg_stat_activity` confirms `0` leftover `application_name='flowcore'` sessions after clean shutdown | `TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step` (`cmd/flowcore`) | PASS |
| `DB-022` | `VerifySchema` never auto-creates `flowcore` schema on empty DB, then verifies cleanly after `migrations.Apply` | `TestDB022_MigrationsApplyAndStoreVerifySchemaConsistency` (`internal/store/postgres`) | PASS |
| `DB-023` | 50 concurrent `GET /health/ready` requests with `MaxConns=5` return `50/50` `200 ready` with `pg_stat_activity <= 5` | `TestDB023_HTTPConcurrentHealthReadyBoundedConnections` (`internal/api`) | PASS |

### 16-step outage & real `pg_ctl` restart recovery acceptance

Executed both via `TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step` (TCP fault proxy) and against a real `pg_ctl stop -m fast` / `pg_ctl start` PostgreSQL `18.6` cluster cycle:

- Real `pg_ctl stop -m fast` outage detection: `373.08 ms` total including `pg_ctl stop` (TCP proxy hard break: `2.76 ms`).
- Real `pg_ctl start` recovery: `612.81 ms` total including `pg_ctl start` (`141.62 ms` probe recovery after start; TCP proxy resume: `88.81 ms`).
- Graceful `CTRL_BREAK_EVENT` shutdown -> exit `0`: `18.26 ms` after `pg_ctl` cycle (`3.50 ms` / `5.00 ms` with unreachable DB), `0` leaked PG sessions.

### Section 27 measured baseline (PostgreSQL 18.6 `windows/amd64`, Go `1.27.4`, i5-6200U @ 2.30GHz, 7.9 GB RAM)

- Store `conn_establish` (20x): `65.73 ms/op` (`p50 = 46.36 ms`, `p95 = 153.7 ms`, `116351 B/op`, `488 allocs/op`)
- Store `readiness_check` (200x): `0.894 ms/op` (`p50 = 0.654 ms`, `p95 = 1.663 ms`, `22508 B/op`, `86 allocs/op`)
- Store `pool_acquire_release` (200x): `216.0 ns/op` (`11 B/op`, `0 allocs/op`)
- `flowcore.exe` idle RSS: `WorkingSet64 = 53.69 MB`, `PrivateMemorySize64 = 46.19 MB` (`57.85 MB` WorkingSet post-load); `1` idle PG session (`MaxConns=10`, `MinConns=0`), `0` after shutdown.
- `/health/live` HTTP latency (200 reqs): `p50 = 0.902 ms`, `p95 = 1.682 ms`, `max = 3.11 ms`.
- `/health/ready` HTTP latency (200 reqs): `p50 = 1.949 ms`, `p95 = 3.308 ms`, `max = 5.061 ms`.

Note: `feat/database-connectivity` has not been pushed yet; remote GitHub Actions CI run URLs (`scripts/phase02-ci-integration.sh` against `postgres:18.7`) will be recorded after pushing the PR.

---

## Phase 03+ — Execution engine & workers (NOT RUN / NOT IMPLEMENTED)

100/1,000-task persistence, identical/conflicting idempotency keys, concurrent `SKIP LOCKED` workers, temporary/permanent failures, exhausted retries, worker kill + lease expiry, stale completion rejection, job server restart recovery, commit-before-ack idempotent effects, malformed/oversized job requests, heartbeat renewal, mixed outcome counts, repeat acknowledgment, and bounded worker concurrency are **not implemented and not run**.
