# Technical debt

## Resolved in Phase 01, Phase 02 & Phase 03

- ~~Temporary Go 1.23 module minimum~~: Resolved (`go.mod` and `.github/workflows/ci.yml` pinned to `go 1.27.4`).
- ~~PostgreSQL Compose and CI unverified~~: Resolved for Phase 01 (PR #26 CI `47243796444` @ `665d1fa`) and Phase 02 (PR #27 CI `48034570204` @ `4f84797`). Phase 03 adds `scripts/phase03-ci-integration.sh` and `scripts/phase03-demo.{sh,ps1}` (remote Phase 03 CI run pending push of `feat/durable-job-management`).
- ~~HTTP request body size limits & pagination caps missing~~: Resolved for Phase 03 endpoints (`internal/config/limits.go`, `http.MaxBytesReader` `413`, `LimitsConfig` validation bounds).

## Remaining / deferred technical debt

1. **Statement-level PostgreSQL timeout enforcement**:
   - `Store.WithQueryTimeout(ctx)` and `Store.WithHealthTimeout(ctx)` enforce bounded Go `context.Context` deadlines, which `pgx` propagates as query cancellations. Server-side per-statement `SET LOCAL statement_timeout` or pool `RuntimeParams["statement_timeout"]` is not configured yet; evaluate in Phase 04 when long-running `SKIP LOCKED` / lease-expiry sweep transactions are implemented.
2. **TLS / mTLS enforcement for non-loopback PostgreSQL deployments**:
   - `DatabaseConfig` validates and preserves `sslmode` (`disable|allow|prefer|require|verify-ca|verify-full`), and `.env.example` defaults to `sslmode=disable` for local loopback (`127.0.0.1`). There is not yet a policy guard rejecting `sslmode=disable` when `FLOWCORE_DATABASE_URL` targets a non-loopback host.
3. **HTTP-level rate limiting and per-client quotas**:
   - Phase 03 bounds single-request body size (`MaxRequestBodyBytes`), tasks per job (`MaxTasksPerJob`), and page size (`MaxPageLimit`), and bounds PostgreSQL concurrency via `pgxpool` (`MaxConns=10`). However, there is no per-client HTTP rate limiting, token bucket, or concurrent in-flight submission cap yet; must be added before non-local exposure.
4. **Dedicated `(job_id, id)` index vs 5-branch `UNION ALL` maintenance**:
   - `ListJobTasks` achieves `1.07–1.60 ms` pagination without adding a `0002` migration via explicit 5-status `UNION ALL Merge Append` over `tasks_job_status_idx` (ADR-031). If future migrations add new `flowcore.tasks.status` values, update `listJobTasksUnfiltered*SQL` or add a dedicated `(job_id, id)` index.
5. **Phase 04+ engine readiness composition hook**:
   - `api.NewServerHandler` and `api.NewHandler` accept a single `api.ReadinessChecker` (`*postgres.Store` in `cmd/flowcore`). When Phase 04 introduces `internal/engine` or background lease-expiry sweepers, extend or compose `ReadinessChecker` if engine-specific readiness preconditions are required.
6. **Authentication, authorization, and tenant isolation**:
   - Deliberately deferred for the loopback-only prototype (ADR-010); must be implemented before any non-local or multi-tenant deployment.
7. **Remote CI execution for Phase 03 (`feat/durable-job-management`)**:
   - Local tests (`244` integration tests + unit + 22-step acceptance + benchmarks) passed at `d3f6806`, and `.github/workflows/ci.yml` invokes `scripts/phase03-ci-integration.sh`; remote GitHub Actions CI run URLs are pending push of the Phase 03 PR.
8. **Licensing and toolchain distribution policy**:
   - Open pending owner decision (ADR-011); no public distribution release exists.
