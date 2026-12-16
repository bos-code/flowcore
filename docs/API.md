# REST API

All implemented HTTP responses from `api.NewServerHandler` and `api.NewHandler` (`internal/api/health.go`, `internal/api/jobs.go`, `internal/api/errors.go`) set:

- `Content-Type: application/json`
- `Cache-Control: no-store`
- `X-Request-Id` on all Phase 03 `/v1/jobs*` responses (reusing valid caller `X-Request-Id` matching `^[a-zA-Z0-9._-]{1,64}$`, or generating an RFC 4122 UUIDv4).

---

## Implemented Phase 02 Health & Readiness Endpoints (`internal/api/health.go`)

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

---

## Implemented Phase 03 Durable Job Endpoints (`internal/api/jobs.go`)

### `POST /v1/jobs`

Atomically validates, normalizes, and durably persists a job and all of its tasks in PostgreSQL before returning an acknowledgement, or safely deduplicates / rejects conflicting replays on `idempotency_key`.

#### Request headers & body rules

- **Content-Type**: Must parse via `mime.ParseMediaType` as `application/json` (case-insensitive; e.g., `application/json; charset=utf-8` is accepted). Missing or non-JSON media types return `415 Unsupported Media Type` (`unsupported_media_type`).
- **Body size**: Enforced via `http.MaxBytesReader(w, r.Body, Limits.MaxRequestBodyBytes)` (default `16 MiB` / `16777216` bytes, configurable `1024..67108864`). Oversized bodies return `413 Request Entity Too Large` (`request_too_large`).
- **Strict JSON object decoding**:
  - Must be a non-empty single JSON object (`{...}`). Arrays, primitives, empty bodies, unknown fields (`dec.DisallowUnknownFields()`), malformed JSON, or trailing tokens return `400 Bad Request` (`invalid_json`) without echoing raw request body snippets.
- **Request schema**:

```json
{
  "idempotency_key": "batch-import-2026-12-09-001",
  "tasks": [
    {
      "type": "email.send",
      "payload": {"to": "user@example.com", "template": "welcome"},
      "max_attempts": 3
    }
  ]
}
```

- **`Idempotency-Key` header & body rules** (`validateIdempotencyKey` in `internal/domain/validate.go`):
  - `idempotency_key` may be supplied in the JSON body (`idempotency_key`), in the HTTP `Idempotency-Key` header, or in both.
  - Both sources are validated for valid UTF-8 and absence of ASCII control characters (`< 0x20` or `0x7f`) and trimmed with `strings.TrimSpace`.
  - If **both** are non-empty and differ after trimming -> `400 Bad Request` (`validation_error`, detail code `ambiguous_idempotency_key`).
  - If **both** are empty -> `400 Bad Request` (`validation_error`, detail code `missing_idempotency_key`).
  - Length after trimming must be `<= Limits.MaxIdempotencyKeyBytes` (default `256`, configurable `1..256`) -> `400 Bad Request` (`idempotency_key_too_long`).
- **Task validation & defaults**:
  - `tasks` must contain between `1` (`empty_tasks`) and `Limits.MaxTasksPerJob` (default `5000`, configurable `1..10000`, `too_many_tasks`).
  - Each `tasks[i].type` must be valid UTF-8, free of ASCII control characters, non-blank after trimming (`missing_task_type`), and `<= Limits.MaxTaskTypeBytes` bytes (default `128`, configurable `1..128`, `task_type_too_long`).
  - Each `tasks[i].max_attempts` is optional; omitted defaults to `3` (`domain.DefaultTaskMaxAttempts`). When provided, it must be `1..100` (`invalid_max_attempts`).
  - Each `tasks[i].payload` is optional; omitted or JSON-whitespace-only inputs normalize to `{}`. Embedded NUL bytes (`\x00` or `\u0000` in keys/strings), invalid UTF-8, invalid JSON syntax, or trailing JSON tokens are rejected (`invalid_payload`).
  - **PostgreSQL `jsonb::text` byte bound**: `domain.EstimatePGJSONBTextBytes(canonical)` counts canonical bytes plus 1 space per structural `,` or `:` outside strings to match PostgreSQL `CHECK (octet_length(payload::text) <= 65536)` before hitting the database; exceeding `Limits.MaxTaskPayloadBytes` (default `65536`, configurable `64..65536`) returns `400 Bad Request` (`payload_too_large`).

#### Canonical fingerprint & idempotency semantics (`internal/domain/fingerprint.go`)

`domain.ComputeRequestFingerprint` computes a length-prefixed SHA-256 digest over:
1. Domain separator `"flowcore:job-submission:v1"`
2. Trimmed `idempotency_key`
3. `uint64(len(tasks))`
4. Ordered tasks (`0..N-1`), each contributing `task.Type`, `uint32(task.MaxAttempts)` (post-defaulting), and `task.CanonicalPayload` (compact JSON with lexicographically sorted object keys, HTML escaping disabled, `json.Number` preservation).

Therefore:
- Replaying the exact request or an equivalent request (reordered JSON object keys, whitespace changes, `Idempotency-Key` header vs body, omitted `max_attempts` vs explicit `3`, omitted `payload` vs `{}`) matches the stored `request_hash` -> **`200 OK`** with `"deduplicated": true`, existing `job_id`, current derived `status`, `task_count`, original `created_at`, and **no** `Location` header.
- Reusing `idempotency_key` with any different normalized task type, payload, task order, task count, or `max_attempts` mismatches `request_hash` -> **`409 Conflict`** (`idempotency_conflict`), writing zero new rows.

#### Responses (`POST /v1/jobs`)

- **Initial creation (`201 Created`)** — sets `Location: /v1/jobs/<job_id>`:

```json
{
  "job_id": "0193a5b2-7c1e-7000-8000-123456789abc",
  "idempotency_key": "batch-import-2026-12-09-001",
  "status": "queued",
  "task_count": 1,
  "deduplicated": false,
  "created_at": "2026-12-09T13:00:00Z"
}
```

- **Idempotent replay (`200 OK`)** — same body shape with `"deduplicated": true` and no `Location` header.

---

### `GET /v1/jobs/{id}`

Returns the current derived job status, consistent per-state task counts, and completion percentage from a single PostgreSQL snapshot query (`selectJobProgressSQL`).

- `{id}` must be a canonical 36-character hyphenated UUID (`8-4-4-4-12`, lowercase or uppercase hex). Invalid syntax or the all-zero nil UUID (`00000000-0000-0000-0000-000000000000`) returns `400 Bad Request` (`invalid_job_id`). Note: the HTTP handler rejects invalid UUID syntax (`ParseUUID`), and `Store.GetJobProgress` rejects `jobID.IsZero()` with `domain.ValidationError` (`invalid_job_id` -> `400 Bad Request`).
- Unknown non-zero UUID returns `404 Not Found` (`job_not_found`).

#### Response (`200 OK`)

```json
{
  "job_id": "0193a5b2-7c1e-7000-8000-123456789abc",
  "idempotency_key": "batch-import-2026-12-09-001",
  "status": "queued",
  "total_tasks": 1000,
  "queued_tasks": 1000,
  "running_tasks": 0,
  "retry_wait_tasks": 0,
  "succeeded_tasks": 0,
  "failed_tasks": 0,
  "progress_percent": 0,
  "created_at": "2026-12-09T13:00:00Z"
}
```

- **Derived `status`** (`domain.DeriveJobStatus`):
  - `queued`: all tasks are `queued` (or `total_tasks == 0`).
  - `running`: at least one task is non-terminal (`queued`, `running`, or `retry_wait`) AND at least one task is `running`, `retry_wait`, `succeeded`, or `failed`.
  - `succeeded`: all tasks terminal and `failed_tasks == 0`.
  - `failed`: all tasks terminal and `succeeded_tasks == 0`.
  - `partially_failed`: all tasks terminal with both `succeeded_tasks > 0` and `failed_tasks > 0`.
- **`progress_percent`** (`domain.ComputeProgressPercent`): `(succeeded_tasks + failed_tasks) * 100 / total_tasks`, rounded to 2 decimal places and clamped to `[0, 100]`.

---

### `GET /v1/jobs/{id}/tasks`

Returns a deterministic, keyset-paginated slice of task summaries for job `{id}` ordered by `id ASC` (monotonic RFC 9562 UUIDv7 order).

#### Query parameters (`domain.ValidateTaskListQuery`)

| Parameter | Default | Validation |
|---|---|---|
| `status` | *(unfiltered)* | Optional; must be one of `queued`, `running`, `retry_wait`, `succeeded`, `failed` (`invalid_status` -> `400`) |
| `cursor` | *(start from first task)* | Optional; canonical 36-char UUID (`invalid_cursor` -> `400`); returns tasks with `id > cursor` |
| `limit` | `Limits.DefaultPageLimit` (`100`) | Optional integer in `1..Limits.MaxPageLimit` (default max `200`, configurable up to `1000`; `invalid_limit` -> `400`) |

- Unknown job `{id}` returns `404 Not Found` (`job_not_found`) even when filtered.
- Existing job with zero matching tasks returns `200 OK` with `"tasks": []` (never `null`), `"has_more": false`, and `next_cursor` omitted.
- **Security omission**: `TaskSummary` intentionally excludes `payload` and `lease_token` (`payload` is never selected or returned in list responses).

#### Response (`200 OK`)

```json
{
  "job_id": "0193a5b2-7c1e-7000-8000-123456789abc",
  "tasks": [
    {
      "id": "0193a5b2-7c1e-7001-8000-abcdef012345",
      "job_id": "0193a5b2-7c1e-7000-8000-123456789abc",
      "task_type": "synthetic",
      "status": "queued",
      "attempt_count": 0,
      "max_attempts": 3,
      "next_run_at": "2026-12-09T13:00:00Z",
      "created_at": "2026-12-09T13:00:00Z"
    }
  ],
  "next_cursor": "0193a5b2-7c1e-70c8-8000-abcdef012345",
  "has_more": true
}
```

(`finished_at` and `next_run_at` are omitted when `NULL`; `next_cursor` is omitted when `has_more` is `false`.)

---

## Structured JSON Error Envelope (`internal/api/errors.go`)

All Phase 03 `/v1/jobs*` error responses use a single sanitized JSON envelope:

```json
{
  "error": {
    "code": "validation_error",
    "message": "job submission validation failed",
    "request_id": "550e8400-e29b-41d4-a716-446655440000",
    "details": [
      {
        "field": "tasks[0].payload",
        "code": "payload_too_large",
        "message": "normalized JSONB text size (65537 bytes) exceeds maximum of 65536 bytes"
      }
    ]
  }
}
```

(`details` is omitted when not applicable.)

### HTTP Status & Error Code Matrix

| HTTP Status | `error.code` | Trigger / Condition |
|---|---|---|
| `400 Bad Request` | `invalid_json` | Empty/nil body, non-object JSON, malformed JSON, unknown field, trailing tokens |
| `400 Bad Request` | `validation_error` | `POST /v1/jobs` domain validation (`missing_idempotency_key`, `ambiguous_idempotency_key`, `idempotency_key_too_long`, `invalid_utf8`, `control_characters`, `empty_tasks`, `too_many_tasks`, `missing_task_type`, `task_type_too_long`, `invalid_max_attempts`, `invalid_payload`, `payload_too_large`, or store `constraint_violation`) |
| `400 Bad Request` | `invalid_query` | `GET /v1/jobs/{id}/tasks` query validation (`invalid_status`, `invalid_cursor`, `invalid_limit`) |
| `400 Bad Request` | `invalid_job_id` | Malformed `{id}` UUID path parameter or all-zero `00000000-0000-0000-0000-000000000000` UUID |
| `404 Not Found` | `job_not_found` | Job UUID does not exist (`GET /v1/jobs/{id}` or `GET /v1/jobs/{id}/tasks`) |
| `405 Method Not Allowed` | *(Go `http.ServeMux`)* | Unsupported HTTP method on a registered route (e.g., `POST /health/live`, `DELETE /v1/jobs/{id}`) |
| `409 Conflict` | `idempotency_conflict` | `idempotency_key` already persisted with a different canonical `request_hash` |
| `413 Request Entity Too Large` | `request_too_large` | `POST /v1/jobs` request body exceeds `Limits.MaxRequestBodyBytes` |
| `415 Unsupported Media Type` | `unsupported_media_type` | `POST /v1/jobs` `Content-Type` is missing or not `application/json` |
| `500 Internal Server Error` | `internal_error` | Unclassified internal error (never echoes DSNs, SQL, or payloads) |
| `503 Service Unavailable` | `database_unavailable` | PostgreSQL unreachable / connection lost / canceled |
| `503 Service Unavailable` | `database_timeout` | Query or connection timeout (`FLOWCORE_DB_QUERY_TIMEOUT` / SQLSTATE `57014`) |
| `503 Service Unavailable` | `shutting_down` | Store closed / server shutting down |
| `503 Service Unavailable` | `service_unavailable` | Store `nil`, permission denied, schema missing, or schema incompatible |

---

## Implemented Phase 04 Worker Endpoints (`internal/api/workers.go`)

Registered only when the store is present **and** `FLOWCORE_WORKER_TOKEN` is set (ADR-035). Without a token every route below returns `404 Not Found`.

**Auth.** Every request needs `Authorization: Bearer <FLOWCORE_WORKER_TOKEN>` (scheme case-insensitive). The token is compared by SHA-256 digest in constant time. A missing or wrong token gets `401 unauthorized` with `WWW-Authenticate: Bearer realm="flowcore-worker"`, before the store is touched.

**Bodies.** `Content-Type: application/json`, at most 128 KiB, a single JSON object, unknown fields and trailing data rejected (same rules as `POST /v1/jobs`).

**Guarantee.** Execution is at-least-once. A handler may run more than once for the same task; workers must make side effects idempotent.

### `POST /v1/workers/claim`

Request: `{"worker_id": "w-1", "task_types": ["email"], "max_tasks": 10}`. `worker_id` 1–128 bytes, no control characters, and never the worker token. `task_types` 1–32 distinct, non-blank names. `max_tasks` 1 to `FLOWCORE_CLAIM_MAX_BATCH` (default 32, at most 256).

`200 OK`:

```json
{
  "lease_duration_ms": 30000,
  "heartbeat_interval_ms": 10000,
  "tasks": [
    {"task_id": "…", "job_id": "…", "task_type": "email", "payload": {}, "attempt": 1,
     "max_attempts": 3, "lease_token": "…", "lease_expires_at": "2026-12-13T07:00:30Z"}
  ]
}
```

`tasks` is `[]` when nothing is ready. Tasks are leased oldest `next_run_at` first per type, with `FOR UPDATE SKIP LOCKED`, so concurrent claimers never get the same task.

### `POST /v1/tasks/{task_id}/heartbeat`

Request: `{"lease_token": "…"}`. `200 OK`: `{"lease_expires_at": "…"}` (extended by the configured lease duration, from the database clock).

### `POST /v1/tasks/{task_id}/complete`

Request: `{"lease_token": "…", "result": {…}}`. `result` is optional; `null` stores nothing. Size limit: `FLOWCORE_MAX_TASK_RESULT_BYTES` of raw JSON (default 16 KiB, at most 64 KiB); the database also caps the stored `jsonb` text at 64 KiB, which can be longer than the raw JSON, and returns `result_too_large` if it is exceeded. A value `jsonb` cannot store (such as `\u0000`) gets `invalid_result`.

### `POST /v1/tasks/{task_id}/fail`

Request: `{"lease_token": "…", "retryable": true, "error_code": "upstream_timeout", "error_message": "…"}`. `retryable` is required. `error_code` 1–64 bytes of `[a-z0-9_.-]`, required; `error_message` at most `FLOWCORE_MAX_ERROR_MESSAGE_BYTES` (default and maximum 1024 bytes). A retryable failure with attempts left moves the task to `retry_wait` with full-jitter exponential backoff; otherwise it fails permanently.

**Ack response** (`complete` and `fail`, `200 OK`): `{"status": "succeeded", "attempt": 1, "next_run_at": null, "replayed": false}`. A duplicate ack with the same token and the same outcome class returns the stored outcome with `"replayed": true`; `result`, `error_code` and `error_message` are not re-validated on a replay; `next_run_at` is `null` on a replay once the task has moved on.

### `GET /v1/tasks/{task_id}/attempts`

`200 OK`: `{"task_id": "…", "attempts": [{"attempt": 1, "worker_id": "w-1", "outcome": "succeeded", "started_at": "…", "finished_at": "…", "heartbeat_at": null, "lease_expires_at": "…", "error_code": null, "error_message": null}]}`. Lease tokens and results are never returned.

### Worker error codes

| HTTP Status | `error.code` | Condition |
|---|---|---|
| `400` | `invalid_worker_id`, `invalid_task_types`, `invalid_task_id`, `invalid_lease_token`, `validation_error`, `result_too_large`, `invalid_result`, `invalid_json` | Request validation |
| `401` | `unauthorized` | Missing or wrong bearer token |
| `404` | `task_not_found` | Unknown task |
| `409` | `lease_lost` | Token is not the live lease (expired, recovered by the sweeper, or superseded) |
| `409` | `attempt_already_finished` | Token finished with a different outcome class |
| `413` / `415` | `request_too_large` / `unsupported_media_type` | Body limits |
| `503` | as for `/v1/jobs` | Database unavailable, timeout or shutting down |

Logs for these routes carry only `request_id`, `operation`, `duration_ms`, `outcome`, `status_code` and ids; never tokens, payloads, results or error messages.

---

## Deferred Routes

None of the Phase 04 worker routes are deferred any more. Job cancellation and admin routes remain out of scope.

## Execution and capacity

The worker API can retry interrupted work; clients must not infer exactly-once business effects from a single terminal API result. The [benchmark](BENCHMARKS.md#phase-04-worker-execution-mac-baseline) uses bounded job submissions, and the [aggregate capacity target](../ROADMAP.md#capacity-goal-1000000-tasks) does not change request limits.
