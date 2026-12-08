# Security model

## Current trust boundary (Phase 02)

Local trusted clients, operators, and local PostgreSQL instances only. **No HTTP API or worker authentication is implemented yet**; do not expose FlowCore to untrusted networks or store production data.

### Network binding restrictions

- `config.ListenAddr()` (`internal/config/config.go`) restricts `FLOWCORE_LISTEN_ADDR` (default `127.0.0.1:8080`) to **literal loopback IP addresses** (`ip.IsLoopback()`, such as `127.0.0.1` or `::1`) and valid ports `1..65535`. Wildcards (`0.0.0.0`, `::`, `:8080`), hostnames (`localhost`), and LAN/public IPs are rejected at startup.
- `compose.yaml` binds PostgreSQL to `127.0.0.1:${FLOWCORE_DB_PORT:-5432}:5432` and requires `FLOWCORE_DB_PASSWORD` via `${FLOWCORE_DB_PASSWORD:?Set FLOWCORE_DB_PASSWORD in .env}` with no hardcoded password fallback.
- Loopback binding is not sufficient on a hostile shared host.

## Credential redaction and secret isolation

Phase 02 enforces defense-in-depth so database credentials, usernames, passwords, query tokens (`sslpassword`, `token`, etc.), and raw SQL statements never appear in logs, error strings, JSON serialization, or HTTP responses:

1. **Config struct and logging (`internal/config/db.go`)**:
   - `DatabaseConfig.DatabaseURL` is tagged `json:"-"`.
   - `DatabaseConfig.String()`, `SanitizedSummary()`, `LogValue()`, `LogAttrs()`, and `RedactDatabaseURL()` strip userinfo, passwords, fragments, and all query parameters other than validated `sslmode` (`disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`).
   - Unparseable or invalid URLs return `"<redacted-invalid-url>"` or static error messages without echoing any substring of the input.
   - `validateDatabaseURL()` and `postgres.New()` never return or wrap `*pgconn.ParseConfigError` (which embeds the raw connection string).
2. **Driver error sanitization (`internal/store/postgres/errors.go`)**:
   - `ClassifyError` and `sanitizeCause` call `stripSensitiveDriverWrappers`, stripping `*pgconn.ConnectError` (which embeds `*pgconn.Config` including `Password`) and `*pgconn.ParseConfigError` before storage or formatting.
   - `(*postgres.Error).Error()` formats only `Op`, `Reason`, and `SQLState` (`Code`).
3. **HTTP surface and transition logs (`internal/api/health.go`)**:
   - `/health/ready` HTTP `503` bodies only emit `{"status":"not_ready","reason":"<reason>"}` via `sanitizeReadinessReason` (whitelisting the 6 readiness reasons plus `engine_not_configured` when nil).
   - Transition logger (`readinessTracker`) records only `status`, `reason`, `sqlstate`, and `previous` — never raw error messages, DSNs, or SQL.

## Runtime least-privilege separation

- `cmd/flowcore` never executes DDL or auto-migrates (`Store.VerifySchema` is read-only).
- `Store.VerifySchema` explicitly checks `has_schema_privilege(current_user, 'flowcore', 'USAGE')`, `has_table_privilege(..., 'flowcore.schema_migrations', 'SELECT')`, and `has_table_privilege(..., 'flowcore.jobs|tasks|task_attempts', 'SELECT, INSERT, UPDATE')`. Missing privileges fail readiness with `503 database_permission_denied`, enabling production deployments to separate a restricted runtime role from the migration-owner role.
- `cmd/migrate` runs `psql -X -w` (disables `.psqlrc` and interactive password prompts) with `SET LOCAL search_path = pg_catalog, pg_temp;` inside an advisory-locked transaction.

## Bounded resource limits

- **PostgreSQL pool & timeouts**: `FLOWCORE_DB_MAX_CONNS` bounded `1..256` (default `10`), `ConnectTimeout` `<= 5m` (default `5s`), `QueryTimeout` `<= 5m` (default `5s`), `HealthTimeout` `<= 1m` and `<= QueryTimeout` (default `2s`).
- **HTTP server (`cmd/flowcore/main.go`)**: `ReadHeaderTimeout: 5s`, `ReadTimeout: 10s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `MaxHeaderBytes: 16 << 10` (16 KiB).
- **Probe storm protection**: `Store.CheckReadiness` coalesces concurrent `/health/ready` requests into a single in-flight probe bounded by `HealthTimeout`.

## Dependency & CI security hygiene

- `.github/workflows/ci.yml` runs with `permissions: contents: read`.
- Linux CI runs `go run golang.org/x/vuln/cmd/govulncheck@latest ./...` and `go test -race ./...`.
- Local `govulncheck ./...` on `feat/database-connectivity` (Go `1.27.4`, `pgx/v5` `v5.13.0`, `puddle/v2` `v2.2.3`) reported zero vulnerabilities.

## Pre-production security requirements (not yet implemented)

Before any non-local or Phase 03+ multi-worker deployment:

- API and worker authentication/authorization credentials and tenant isolation.
- TLS enforcement (`sslmode=require`/`verify-full`) validation for non-loopback PostgreSQL targets.
- HTTP request body size limits, rate limiting, and concurrency limits on job/worker endpoints.
- Log retention, audit trail, and container supply-chain pinning.
