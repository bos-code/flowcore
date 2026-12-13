# Changelog

## Unreleased

### Phase 02 — Database connectivity, schema verification, and readiness (`feat/database-connectivity`)

- Added validated PostgreSQL pool and timeout configuration (`internal/config/db.go`) covering `FLOWCORE_DATABASE_URL` and 8 bounded `FLOWCORE_DB_*` parameters with structural credential redaction (`RedactDatabaseURL`, `LogValue`, `LogAttrs`, `json:"-"`).
- Added `internal/store/postgres` (`pgx/v5` `v5.13.0`, `puddle/v2` `v2.2.3`) with bounded `pgxpool`, Option B non-blocking pool construction (`New`), `Ping`, `WithQueryTimeout`/`WithHealthTimeout`, read-only `VerifySchema` (schema, tables, `has_schema_privilege`/`has_table_privilege`, and SHA-256 migration ledger check reusing `migrations.Expected()`), single-flight `CheckReadiness`, shutdown gating (`MarkShuttingDown`), and SQLSTATE `ClassifyError` with driver secret stripping.
- Wired `cmd/flowcore` and `internal/api/health.go` to live `Store.CheckReadiness` (`GET /health/live` -> `200 alive`; `GET /health/ready` -> `200 ready` or `503` with sanitized `reason` and `Cache-Control: no-store`), transition-only structured JSON logging, and ordered graceful shutdown (`MarkShuttingDown` -> `srv.Shutdown` -> `store.Close`).
- Added `.env.example` Phase 02 pool defaults, `scripts/phase02-demo.sh`, `scripts/phase02-demo.ps1`, `scripts/phase02-ci-integration.sh`, `.github/workflows/ci.yml` Phase 02 checks, unit tests, `DB-001`..`DB-023` integration/acceptance tests, Section 27 baseline benchmarks, 12 Phase 02 ADRs (`ADR-015`..`ADR-026`), and checkpoint documentation.

### Phase 01 — PostgreSQL schema & migrations (`feat/postgres-foundation`, PR #26 @ `665d1fa`)

- Added `migrations/0001_execution.sql` (`flowcore.jobs`, `flowcore.tasks`, `flowcore.task_attempts`, state/attempt/payload/lease constraints, deferred `task_current_attempt_fk`, partial indexes).
- Added transactional `psql`-backed migration runner (`migrations/migrate.go`, `cmd/migrate`), `migrations.Expected()`, integration suite (`migrations/integration_test.go`), and isolated Compose CI (`scripts/postgres-integration.sh`).

### Phase 00 — Repository foundation (`main` @ `c58193e`)

- Initial HTTP scaffold, loopback listen-address configuration validation, health checks, development tooling, and engineering baseline.

No release or version tag has been published.
