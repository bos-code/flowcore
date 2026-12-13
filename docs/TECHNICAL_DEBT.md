# Technical debt

## Resolved in Phase 01 & Phase 02

- ~~Temporary Go 1.23 module minimum~~: Resolved (`go.mod` and `.github/workflows/ci.yml` pinned to `go 1.27.4`).
- ~~PostgreSQL Compose and CI unverified~~: Resolved for Phase 01 (PR #26 CI passed at `665d1fa` via `scripts/postgres-integration.sh`); Phase 02 adds `scripts/phase02-ci-integration.sh` and `scripts/phase02-demo.{sh,ps1}` (remote Phase 02 CI run pending push of `feat/database-connectivity`).

## Remaining / deferred technical debt

1. **Statement-level PostgreSQL timeout enforcement**:
   - `Store.WithQueryTimeout(ctx)` and `Store.WithHealthTimeout(ctx)` enforce bounded Go `context.Context` deadlines, which `pgx` propagates as query cancellations. Server-side per-statement `SET LOCAL statement_timeout` or pool `RuntimeParams["statement_timeout"]` is not configured in Phase 02; evaluate in Phase 03 when long-running `SKIP LOCKED` / sweep transactions are implemented.
2. **TLS / mTLS enforcement for non-loopback PostgreSQL deployments**:
   - `DatabaseConfig` validates and preserves `sslmode` (`disable|allow|prefer|require|verify-ca|verify-full`), and `.env.example` defaults to `sslmode=disable` for local loopback (`127.0.0.1`). There is not yet a policy guard rejecting `sslmode=disable` when `FLOWCORE_DATABASE_URL` targets a non-loopback host.
3. **Phase 03 engine readiness composition hook**:
   - `api.NewHandler` accepts a single `api.ReadinessChecker` (`*postgres.Store` in `cmd/flowcore`). When Phase 03 introduces `internal/engine` or background sweeper loops, extend or compose `ReadinessChecker` if engine-specific readiness preconditions are required.
4. **Authentication, authorization, and tenant isolation**:
   - Deliberately deferred for the loopback-only prototype (ADR-010); must be implemented before any non-local or multi-tenant deployment.
5. **Licensing and toolchain distribution policy**:
   - Open pending owner decision (ADR-011); no public distribution release exists.
