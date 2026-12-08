# Requirements — Phase 00–02 Status Matrix

All requirements remain **planned / unverified** for full end-to-end execution unless explicitly marked below. **P0** is milestone-critical. Phase 02 advances only database connectivity, configuration/pool limits, readiness/logging, CI integration, and engineering documentation — it does **not** implement job submission, worker execution, leases, or retries.

| ID | Requirement | Priority | Phase 00–02 Status | Satisfied Criteria (Verified) | Remaining Scope (Not Implemented) |
|---|---|---|---|---|---|
| FC-001 | Reproducible local environment | P0 | **Partial (Phase 00–02 complete)** | `compose.yaml` (`postgres:18.7`, loopback-bound `127.0.0.1`), `.env.example`, `Makefile`, `scripts/postgres-integration.sh`, `scripts/phase02-demo.sh`, `scripts/phase02-demo.ps1`, Go `1.27.4` toolchain | Worker CLI / Phase 03+ demo workflow scripts |
| FC-002 | PostgreSQL schema and migrations | P0 | **Partial (DDL, migrations, runtime verification complete)** | Phase 01 `migrations/0001_execution.sql`, `migrations/migrate.go`, `cmd/migrate`; Phase 02 `Store.VerifySchema` schema/table/privilege/checksum verification + `pgxpool` connectivity (`internal/store/postgres`) | Runtime job/task/attempt SQL queries in `internal/store/postgres` and `internal/engine` (Phase 03+) |
| FC-003 | Durable job submission | P0 | Not implemented | Schema table `flowcore.jobs` exists | `POST /v1/jobs`, transactional job+tasks persistence, validation |
| FC-004 | Submission idempotency | P0 | Not implemented | Unique `idempotency_key` & `request_hash` schema columns exist | Handler & store conflict (`409`) / replay logic |
| FC-005 | Atomic task claiming | P0 | Not implemented | `tasks_claim_idx` & `task_attempts` schema exist | `SKIP LOCKED` claim transaction & `POST /v1/workers/claim` |
| FC-006 | Registered task handlers | P0 | Not implemented | — | Handler registry & dispatch |
| FC-007 | Concurrent worker execution | P0 | Not implemented | — | `cmd/worker` / `internal/worker` concurrency pool |
| FC-008 | Persistent execution results | P0 | Not implemented | Schema outcome constraints exist | `/complete`, `/fail` persistence |
| FC-009 | Attempt history | P0 | Not implemented | `flowcore.task_attempts` schema exists | Runtime attempt insertion & querying |
| FC-010 | Bounded retries | P0 | Not implemented | Schema `attempt_count <= max_attempts` constraint exists | Backoff calculation & `retry_wait` transitions |
| FC-011 | Leases and heartbeats | P0 | Not implemented | Schema `lease_token`, `lease_expires_at`, `task_current_attempt_fk` exist | Heartbeat API & lease renewal SQL |
| FC-012 | Expired lease recovery | P0 | Not implemented | `tasks_expired_lease_idx` exists | Lease expiry sweeper & recovery transitions |
| FC-013 | Stale attempt rejection | P0 | Not implemented | `task_current_attempt_fk` & `task_attempts_one_running_idx` exist | Runtime fencing token checks on heartbeat/complete/fail |
| FC-014 | Job status and progress | P0 | Not implemented | `tasks_job_status_idx` exists | `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks` |
| FC-015 | Server restart recovery | P0 | Not implemented (for jobs) | *(Note: Phase 02 verified server/DB restart readiness recovery only)* | Pending/running job recovery across server restarts |
| FC-016 | Idempotent test handler | P0 | Not implemented | — | Synthetic idempotent effect handler & store |
| FC-017 | Logs and health | P1 | **Partial (Phase 02 health & readiness logs complete)** | `GET /health/live` (`200 alive`), `GET /health/ready` (`200 ready` / `503` 6 sanitized reasons + `engine_not_configured`), `Cache-Control: no-store`, structured JSON `slog` with transition-only readiness logging and secret redaction | Job/task correlation fields (`job_id`, `task_id`, `worker_id`) in execution logs (Phase 03+) |
| FC-018 | Input validation and resource limits | P0 | **Partial (Phase 02 config, pool, and HTTP server limits complete)** | Loopback-only `ListenAddr`, fail-fast `DatabaseConfig` validation & bounds (`MaxConns` `1..256`, bounded connect/query/health/lifetime/idle timeouts), single-flight readiness coalescing, `http.Server` read/write/header/idle timeouts & `MaxHeaderBytes` (16 KiB) | Job/task HTTP payload validation, body size caps, pagination, worker concurrency limits (Phase 03+) |
| FC-019 | Automated testing and CI | P0 | **Partial (Phase 00–02 unit, integration, race, vuln, and outage CI complete)** | `.github/workflows/ci.yml` (`ubuntu-latest` + `windows-latest` `verify`, `-race`, `govulncheck`, `-tags=integration` compile check, `PostgreSQL integration` running `scripts/postgres-integration.sh` and `scripts/phase02-ci-integration.sh` with strict non-skip checks); `feat/database-connectivity` verified locally (`DB-001`..`DB-023` + 16-step outage/restart) | Phase 03+ engine, worker, and 1,000-task E2E CI suites |
| FC-020 | Reproducible performance measurements | P1 | **Partial (Phase 02 DB baseline only)** | Section 27 Phase 02 resource baseline (`BenchmarkSection27StoreBaseline`, HTTP health latency, RSS, idle connections, outage/recovery/shutdown timings on PG 18.6) | 100 / 1,000 / 10,000-task execution throughput & claim latency benchmarks (`docs/BENCHMARKS.md`) |
| FC-021 | Engineering documentation | P1 | **Partial (Phase 00–02 docs, 12 Phase 02 ADRs, and checkpoint complete)** | Updated `README.md`, `docs/ARCHITECTURE.md`, `docs/DATABASE.md`, `docs/DEVELOPMENT.md`, `docs/API.md`, `docs/SECURITY_MODEL.md`, `docs/DECISIONS.md` (ADR-001..ADR-026), `docs/REQUIREMENTS.md`, `docs/TEST_PLAN.md`, `docs/STATUS.md`, `docs/DEFECTS.md`, `docs/TECHNICAL_DEBT.md`, `CHANGELOG.md`, checkpoints | Phase 03+ engine/worker/SDK documentation updates |

## Deferred Week 1 / Phase 03+ functional acceptance gate

The two-worker / 1,000-task functional acceptance gate (retries, worker kill, lease expiry, stale token rejection, independent persisted counts, duplicate-free test effects) remains **unimplemented and not executed** until Phase 03+.
