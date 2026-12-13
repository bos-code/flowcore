# REST API

## Implemented Phase 02 HTTP contract (`internal/api/health.go`)

All implemented responses set:

- `Content-Type: application/json`
- `Cache-Control: no-store`

### `GET /health/live`

Process liveness probe. Never queries PostgreSQL and always returns `200 OK` while the HTTP server is running (including when PostgreSQL is unreachable, unmigrated, or during graceful shutdown draining):

```json
{"status":"alive"}
```

### `GET /health/ready`

Database and schema readiness probe backed by `ReadinessChecker.CheckReadiness(r.Context())` (`*postgres.Store` in `cmd/flowcore`):

- **Healthy (`200 OK`)**: live `SELECT 1` ping succeeded, `flowcore` schema and all 4 required tables exist, runtime role passes `has_schema_privilege` / `has_table_privilege` checks, and `flowcore.schema_migrations` matches `migrations.Expected()` checksums:

```json
{"status":"ready"}
```

- **Not ready (`503 Service Unavailable`)**: returns a fixed sanitized `reason` token without ever exposing DSNs, usernames, passwords, query tokens, hostnames, or raw SQL:

```json
{"status":"not_ready","reason":"<reason>"}
```

Supported `reason` values:

| `reason` | HTTP status | Meaning |
|---|---|---|
| `database_unavailable` | `503` | PostgreSQL unreachable, connection dropped/refused, canceled context, nonexistent DB (`3D000`), server shutting down (`57P01`/`57P02`/`57P03`), or fallback for unclassified errors |
| `database_timeout` | `503` | Connect, ping, schema check, or readiness probe exceeded `FLOWCORE_DB_HEALTH_TIMEOUT` / `57014` |
| `schema_missing` | `503` | `flowcore` schema absent, required tables missing (`schema_migrations`, `jobs`, `tasks`, `task_attempts`), or empty migration ledger |
| `schema_incompatible` | `503` | Applied migration ledger version, name, count, or SHA-256 checksum mismatches `migrations.Expected()` |
| `database_permission_denied` | `503` | Auth failure (`28000`/`28P01`), SQLSTATE `42501`, or missing schema `USAGE` / table `SELECT`/`INSERT`/`UPDATE` privileges |
| `shutting_down` | `503` | Server received shutdown signal (`store.MarkShuttingDown()`) or pool closed (`store.Close()`) |
| `engine_not_configured` | `503` | Returned only when `NewHandler` / `Handler()` is constructed with a `nil` `ReadinessChecker` |

### Other methods and routes

- Non-`GET` methods on `/health/live` or `/health/ready` (e.g., `POST /health/live`) return `405 Method Not Allowed`.
- Unimplemented routes (including `/v1/jobs`) return `404 Not Found`.

## Proposed (NOT implemented — deferred to Phase 03+)

`POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks`, `POST /v1/workers/claim`, `POST /v1/tasks/{id}/heartbeat`, `POST /v1/tasks/{id}/complete`, and `POST /v1/tasks/{id}/fail`.

Job submission must commit before acceptance; conflicting idempotency key => `409 Conflict`. Worker updates require current lease/token. Limit request bodies, use paginated tasks, and return structured sanitized errors. **None of these job or worker routes exist yet; do not treat them as an active contract.**
