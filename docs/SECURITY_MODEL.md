# Security model

## Current trust boundary (Phase 03)

Local trusted clients, operators, and local PostgreSQL instances only. Job submission endpoints have **no authentication**. Worker endpoints use one shared bearer token (`FLOWCORE_WORKER_TOKEN`, ADR-035) with no per-worker identity. Do not expose FlowCore to untrusted networks or store production data.

### Network binding restrictions

- `config.ListenAddr()` (`internal/config/config.go`) restricts `FLOWCORE_LISTEN_ADDR` (default `127.0.0.1:8080`) to **literal loopback IP addresses** (`ip.IsLoopback()`, such as `127.0.0.1` or `::1`) and valid ports `1..65535`. Wildcards (`0.0.0.0`, `::`, `:8080`), hostnames (`localhost`), and LAN/public IPs are rejected at startup.
- `compose.yaml` binds PostgreSQL to `127.0.0.1:${FLOWCORE_DB_PORT:-5432}:5432` and requires `FLOWCORE_DB_PASSWORD` via `${FLOWCORE_DB_PASSWORD:?Set FLOWCORE_DB_PASSWORD in .env}` with no hardcoded password fallback.
- Loopback binding is not sufficient on a hostile shared host.

## Phase 03 HTTP & persistence input defenses

1. **SQL injection defense (`internal/store/postgres/jobs.go`)**:
   - All job creation, batch task insert (`unnest($1::uuid[], $3::text[], $4::text[], $5::int4[])`), progress aggregation (`$1`), and keyset pagination queries (`$1..$4`) use static SQL templates with PostgreSQL positional bind parameters (`$N`) — zero string concatenation or dynamic SQL construction.
2. **Request framing, media type, and body size bounds (`internal/api/jobs.go`)**:
   - `hasJSONContentType` validates `Content-Type` via `mime.ParseMediaType` (`application/json` required, else `415 unsupported_media_type`).
   - `decodeJobSubmissionBody` wraps `r.Body` with `http.MaxBytesReader(w, r.Body, s.limits.MaxRequestBodyBytes)` (`413 request_too_large` on overflow, default `16 MiB`, max `64 MiB`).
   - Strict JSON object decoding: requires `{...}`, enables `dec.DisallowUnknownFields()`, rejects trailing tokens (`io.EOF` check), and returns sanitized `400 invalid_json` messages without reflecting request body fragments.
3. **Domain & JSONB payload sanitization (`internal/domain/validate.go`, `fingerprint.go`)**:
   - `validateTextSafe` rejects invalid UTF-8 and ASCII control characters (`< 0x20` or `0x7f`) on `Idempotency-Key` header, `idempotency_key` body field, and `task_type`.
   - `CanonicalizeJSON` rejects invalid UTF-8, embedded NUL bytes (`0x00`), `\u0000` escapes in strings or object keys (which PostgreSQL `jsonb` rejects), and trailing JSON tokens without echoing raw payload text.
   - `EstimatePGJSONBTextBytes` enforces `Limits.MaxTaskPayloadBytes` (capped at `65536` matching `CHECK (octet_length(payload::text) <= 65536)`).
   - `ParseUUID` enforces strict 36-character canonical `8-4-4-4-12` hex UUID syntax; `Store.GetJobProgress` and `ValidateTaskListQuery` reject the nil zero UUID (`00000000-0000-0000-0000-000000000000`).
4. **Idempotency hash integrity**:
   - `ComputeRequestFingerprint` uses length-prefixed SHA-256 framing with domain separator `"flowcore:job-submission:v1"` so differing field boundaries cannot collide (`"ab"+"c"` vs `"a"+"bc"`), and `CreateJob` checks full 32-byte equality (`bytes.Equal`) before deduplicating.
5. **`X-Request-Id` header sanitization (`internal/api/jobs.go`)**:
   - `isValidRequestID` accepts caller-supplied `X-Request-Id` only when length is `1..64` and every byte matches `[a-zA-Z0-9._-]`, preventing header/log injection (`\r`, `\n`, control chars, or oversized headers). Invalid or missing headers are replaced with a freshly generated RFC 4122 UUIDv4 (`domain.NewUUIDv4`).
6. **Payload & lease-token omission (`internal/domain/job.go`, `internal/store/postgres/jobs.go`, `internal/api/jobs.go`)**:
   - `GET /v1/jobs/{id}/tasks` never selects or serializes `payload` or `lease_token` (`TaskSummary` omits both), preventing task payload exposure or Phase 04+ fencing-token leakage via read APIs.
   - Request logs (`jobServer.logRequest`) record only `request_id`, `operation`, `duration_ms`, `outcome`, `status_code`, `job_id`, `task_count`, and `error_category` — never task payloads, idempotency keys (when rejected), or DSNs.

## Credential redaction and secret isolation

Phase 02–03 enforce defense-in-depth so database credentials, usernames, passwords, query tokens (`sslpassword`, `token`, etc.), raw SQL statements, and task payloads never appear in logs, error strings, JSON serialization, or HTTP responses:

1. **Config struct and logging (`internal/config/db.go`)**:
   - `DatabaseConfig.DatabaseURL` is tagged `json:"-"`.
   - `DatabaseConfig.String()`, `SanitizedSummary()`, `LogValue()`, `LogAttrs()`, and `RedactDatabaseURL()` strip userinfo, passwords, fragments, and all query parameters other than validated `sslmode`.
   - Unparseable or invalid URLs return `"<redacted-invalid-url>"` or static error messages without echoing input substrings.
   - `validateDatabaseURL()` and `postgres.New()` never return or wrap `*pgconn.ParseConfigError`.
2. **Driver & store error sanitization (`internal/store/postgres/errors.go`, `jobs.go`)**:
   - `ClassifyError` and `sanitizeCause` strip `*pgconn.ConnectError` and `*pgconn.ParseConfigError`.
   - `classifyCreateJobError` maps SQLSTATE `23514` (`CHECK` violation) and `22P02` (`invalid input syntax for type json`) to sanitized `domain.ErrValidation` without echoing the offending JSON payload.
3. **HTTP surface and transition logs (`internal/api/health.go`, `internal/api/errors.go`)**:
   - `/health/ready` `503` emits only fixed `reason` enum tokens; `/v1/jobs*` errors emit only sanitized `APIErrorResponse` codes/messages.
   - Tested explicitly in `TestPhase03_HTTPDatabaseOutageReturns503WithZeroRowsAndNoSecretLeakage` with synthetic credentials, tokens, and secret payloads.

## Runtime least-privilege separation

- `cmd/flowcore` never executes DDL or auto-migrates (`Store.VerifySchema` is read-only).
- `Store.VerifySchema` checks `has_schema_privilege(current_user, 'flowcore', 'USAGE')`, `has_table_privilege(..., 'flowcore.schema_migrations', 'SELECT')`, and `has_table_privilege(..., 'flowcore.jobs|tasks|task_attempts', 'SELECT, INSERT, UPDATE')`. Missing privileges fail readiness with `503 database_permission_denied`.
- `cmd/migrate` runs `psql -X -w` with `SET LOCAL search_path = pg_catalog, pg_temp;` inside an advisory-locked transaction.

## Bounded resource limits

- **PostgreSQL pool & timeouts (`internal/config/db.go`)**: `FLOWCORE_DB_MAX_CONNS` (`1..256`, default `10`), `ConnectTimeout` (`<= 5m`, default `5s`), `QueryTimeout` (`<= 5m`, default `5s`), `HealthTimeout` (`<= 1m` and `<= QueryTimeout`, default `2s`).
- **Submission & pagination bounds (`internal/config/limits.go`)**: `MaxRequestBodyBytes` (`1024..64 MiB`, default `16 MiB`), `MaxTasksPerJob` (`1..10000`, default `5000`), `MaxTaskPayloadBytes` (`64..65536`, default `65536`), `MaxIdempotencyKeyBytes` (`1..256`, default `256`), `MaxTaskTypeBytes` (`1..128`, default `128`), `DefaultPageLimit` (`1..MaxPageLimit`, default `100`), `MaxPageLimit` (`1..1000`, default `200`).
- **HTTP server (`cmd/flowcore/main.go`)**: `ReadHeaderTimeout: 5s`, `ReadTimeout: 10s`, `WriteTimeout: 10s`, `IdleTimeout: 30s`, `MaxHeaderBytes: 16 << 10` (16 KiB).
- **Probe storm protection**: `Store.CheckReadiness` coalesces concurrent `/health/ready` requests into a single in-flight probe bounded by `HealthTimeout`.

## Worker authentication (Phase 04 P3)

- One shared token, at least 32 bytes of valid UTF-8 with no whitespace, control or format characters, read from `FLOWCORE_WORKER_TOKEN`. It is excluded from JSON, logs and `LogAttrs()`.
- The server keeps only its SHA-256 digest and compares digests with `subtle.ConstantTimeCompare`, so the check takes the same time for any wrong token.
- Without a token the worker routes are not registered (404), so a missing setting fails closed.
- The handler keeps only the digest, not the token. A client `X-Request-Id` equal to the token is replaced, and a `worker_id` equal to it is rejected, so the token cannot reach logs or the database that way.
- Job submission has no authentication, so anyone who can reach the API can enqueue tasks that token-holding workers will run. Until API authentication exists, keep FlowCore on a trusted network.
- Any holder of the token can claim, ack or fail any task; the lease token fences a single attempt but is not an identity. Per-worker credentials and rotation are deferred (see ADR-035).
- Tested in `TestWorkerAuthRejectsBeforeStore`, `TestWorkerLogsNeverCarrySecretsOrPayloads` and the `cmd/flowcore` startup tests.

## Dependency & CI security hygiene

- `.github/workflows/ci.yml` runs with `permissions: contents: read`.
- Linux CI runs `go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...` (pinned since 2026-12-13) and `go test -race ./...`. New vulnerability findings fail CI and are recorded as defects (see `CI-001`: Go `1.27.4` HTTP/2 findings; fixed by the move to Go `1.27.5` in Phase 04 Stage 0; closed after `main` run `49073501754` passed).

## Pre-production security requirements (not yet implemented)

Before any non-local or multi-worker production deployment:

- API authentication, per-worker credentials with rotation, and tenant isolation.
- HTTP-level rate limiting and per-client request/submission quotas on `/v1/*` endpoints.
- TLS enforcement (`sslmode=require`/`verify-full`) validation for non-loopback PostgreSQL targets.
- Log retention, audit trail, and container supply-chain pinning.

## Phase 04 benchmark isolation

The benchmark uses synthetic tasks and a temporary loopback database. Use a disposable PostgreSQL cluster; the setup role must be able to create and drop the test database. It is not a production tuning tool. The worker token authorizes trusted workers, not tenant isolation; external business writes need their own idempotency controls.
