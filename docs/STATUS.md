# Status — December 8, 2026

## Branch stack & milestone summary

- **Phase 00 (Scaffold, `main` @ `c58193e`)**: PR #1 merged (`cmd/flowcore` loopback HTTP scaffold, `internal/config/config.go`, `internal/api/health.go`, CI workflow).
- **Phase 01 (PostgreSQL schema & migrations, `feat/postgres-foundation` @ `665d1fa`, PR #26)**: Schema (`migrations/0001_execution.sql`), transactional `psql` migration runner (`migrations/migrate.go`, `cmd/migrate`), integration tests, and Compose CI (`scripts/postgres-integration.sh`). GitHub Actions CI passed at `665d1fa`.
- **Phase 02 (PostgreSQL connectivity, readiness & graceful shutdown, `feat/database-connectivity`, stacked on `665d1fa`)**:
  - **Config & redaction (`internal/config/db.go`)**: `DatabaseConfig`, `LoadDatabaseConfig`, `LoadDatabaseConfigFrom`, `RedactDatabaseURL`, `LogValue`/`LogAttrs`, `json:"-"`, fail-fast bounds for all 9 DB env vars.
  - **PostgreSQL store (`internal/store/postgres/`)**: `pgx/v5` (`v5.13.0`) + `pgxpool` (`puddle/v2` `v2.2.3`) with `application_name=flowcore`, Option B non-blocking pool construction (`New`), `Ping`, `WithQueryTimeout`, `WithHealthTimeout`, `VerifySchema` (read-only schema/table/`has_*_privilege`/SHA-256 ledger check reusing `migrations.Expected()`), single-flight `CheckReadiness` + `MarkShuttingDown`, and SQLSTATE `ClassifyError` with secret stripping.
  - **HTTP readiness & server lifecycle (`internal/api/health.go`, `cmd/flowcore/main.go`)**: `GET /health/live` (`200 alive`), `GET /health/ready` (`200 ready` / `503` with 6 sanitized reasons + `engine_not_configured` when nil, `Cache-Control: no-store`, transition-only `slog` logging), ordered shutdown gating (`MarkShuttingDown()` -> `srv.Shutdown()` -> `store.Close()`).
  - **Tooling & CI (`scripts/phase02-demo.sh`, `scripts/phase02-demo.ps1`, `scripts/phase02-ci-integration.sh`, `.github/workflows/ci.yml`)**: Reproducible operator demos and strict non-skipping CI PostgreSQL integration + live binary outage/recovery verification.

## Verification status (`feat/database-connectivity`)

- **Local verification (passed)**:
  - `gofmt -l .`, `go vet ./...`, `go test ./...`, `go build ./...`, `go test -tags=integration -run='^$' ./...`
  - `go run golang.org/x/vuln/cmd/govulncheck@latest ./...` (`No vulnerabilities found.`)
  - Real PostgreSQL `18.6` (`windows/amd64`, Go `1.27.4`) integration & acceptance suite: `DB-001`..`DB-023`, 16-step compiled binary outage & real `pg_ctl` restart recovery, and Section 27 resource baseline.
- **Remote GitHub Actions CI**:
  - PR #26 (`feat/postgres-foundation`) CI passed at `665d1fa`.
  - `feat/database-connectivity` has **not been pushed yet**; remote GitHub Actions CI run URLs (`verify` on `ubuntu-latest`/`windows-latest` + `scripts/phase02-ci-integration.sh` against `postgres:18.7`) will be added after pushing the PR.

## Not yet implemented (deferred to Phase 03+)

- Job submission (`POST /v1/jobs`), job status/task listing (`GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks`), `SKIP LOCKED` worker claim (`POST /v1/workers/claim`), lease heartbeat/complete/fail endpoints, `internal/engine`, `cmd/worker`, and lease-expiry recovery.
- The two-worker / 1,000-task functional acceptance gate and execution throughput benchmarks (`docs/BENCHMARKS.md`) have not been executed yet.
