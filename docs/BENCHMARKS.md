# Benchmarks

> [!IMPORTANT]
> **Persistence-Only Scope (Phase 03)**: All Phase 03 benchmarks below measure **durable job/task persistence and query throughput only** (`POST /v1/jobs`, `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks`) against PostgreSQL `18.6`. **Worker task claiming (`SKIP LOCKED`), execution handlers, bounded retries, lease heartbeats, and lease-expiry recovery are unimplemented until Phase 04+.** Do not interpret `tasks/s` persisted on job submission as completed task execution throughput.

---

## Environment, hardware, and pool configuration

- **Host OS / Arch**: `windows/amd64`
- **CPU / RAM**: Intel Core i5-6200U @ 2.30 GHz, 7.9 GB RAM
- **Toolchain**: Go `1.27.4`
- **Database**: PostgreSQL `18.6` (`x86_64-windows`, local cluster on `127.0.0.1`)
- **Pool configuration**: `FLOWCORE_DB_MAX_CONNS=10`, `FLOWCORE_DB_MIN_CONNS=0`, `ConnectTimeout=2s`, `QueryTimeout=15s` (store bench) / `5s` (HTTP/acceptance), `HealthTimeout=2s`
- **Workload**: Synthetic tasks (`type: "synthetic"`, `payload: {"seq": N}`, `max_attempts: 3`), canonicalized JSONB + SHA-256 request fingerprint + RFC 9562 monotonic UUIDv7 IDs.

---

## Phase 03 Section 11 — Go Store Persistence (`BenchmarkPhase03StorePersistence`)

Measured directly via `internal/store/postgres/jobs_integration_test.go` (`BenchmarkPhase03StorePersistence`):

| Benchmark | Iterations | Avg (`ms/op`) | Ops/s | Tasks/s (persisted) | `p50` | `p95` | `p99` | Bytes/op | Allocs/op |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `create_job_100_tasks` | `129` | `15.83 ms/op` | `63.14` | `6,314` | `11.71 ms` | `39.83 ms` | `52.00 ms` | `60,525` | `479` |
| `create_job_1000_tasks` | `30` | `88.91 ms/op` | `11.25` | `11,248` | `74.18 ms` | `133.0 ms` | `164.6 ms` | `461,828` | `4,085` |
| `create_job_5000_tasks` | `6` | `343.79 ms/op` | `2.914` | `14,568` | `341.8 ms` | `351.0 ms` | `351.0 ms` | `3,070,534` | `20,095` |
| `get_job_progress_1000_tasks` | `946` | `3.487 ms/op` | `286.9` | — | `2.135 ms` | `6.803 ms` | `42.81 ms` | `1,897` | `25` |
| `list_job_tasks_page200_of_1000` | `1,680` | `1.596 ms/op` | `626.9` | — | `1.038 ms` | `4.605 ms` | `10.40 ms` | `124,825` | `2,436` |
| `create_job_100_tasks_concurrent_8` | `391` | `6.538 ms/op` | `152.9` | `15,291` | `32.66 ms` | `85.44 ms` | `674.2 ms` | `60,625` | `479` |

- `Store.Stats` observed at end of `create_job_100_tasks_concurrent_8`: `total=8 idle=8 max=10`.
- Note on `list_job_tasks_page200_of_1000`: Prior to defect fix `P3-001` (5-status `UNION ALL Merge Append` over `tasks_job_status_idx`), the unified query scanned `tasks_pkey` at `180.5 ms/op` (`p50=136.4 ms`). The fix yielded a **113x** throughput gain and **131x** `p50` reduction.

---

## Phase 03 Section 11 — Live HTTP-to-PostgreSQL (`flowcore.exe` + PG `18.6`, `MaxConns=10`)

Measured end-to-end against compiled `flowcore.exe` over loopback HTTP + real PostgreSQL `18.6`:

| Endpoint / Workload | Iterations | Ops/s | Tasks/s (persisted) | `p50` | `p95` | `p99` | `max` |
|---|---:|---:|---:|---:|---:|---:|---:|
| `POST /v1/jobs` (`100` tasks) | `50` | `82.52` | `8,251.9` | `11.813 ms` | `13.606 ms` | `15.887 ms` | `25.811 ms` |
| `POST /v1/jobs` (`1,000` tasks) | `20` | `13.21` | `13,213.4` | `82.407 ms` | `86.871 ms` | `86.871 ms` | `89.555 ms` |
| `POST /v1/jobs` (`5,000` max tasks) | `8` | `2.58` | `12,914.8` | `356.824 ms` | `423.566 ms` | `423.566 ms` | `643.593 ms` |
| `GET /v1/jobs/{id}` (`1,000` tasks) | `200` | `331.80` | — | `2.731 ms` | `4.604 ms` | `11.122 ms` | `16.559 ms` |
| `GET /v1/jobs/{id}/tasks?limit=200` | `200` | `289.04` | — | `2.999 ms` | `6.406 ms` | `7.100 ms` | `7.920 ms` |
| `POST /v1/jobs` (`100` tasks x `10`-client burst) | `50` | `45.35` | `4,534.6` | `110.547 ms` | `687.257 ms` | `750.945 ms` | `820.205 ms` |

### `flowcore.exe` Process Footprint & PostgreSQL Connection Hygiene

- **Idle memory**: `WorkingSet64 = 15.46 MB`, `PrivateMemorySize64 = 46.76 MB`
- **Post-load memory & CPU**: `WorkingSet64 = 18.51 MB`, `PrivateMemorySize64 = 53.05 MB`, `CPU = 2.406s`
- **PostgreSQL sessions (`pg_stat_activity`)**: max `10` (`MaxConns=10`), post-shutdown `0` leaked connections.

---

## PostgreSQL `18.6` `EXPLAIN (ANALYZE, BUFFERS)` Query Plans

Captured via `TestPhase03_ExplainAnalyzeQueryPlans` (`internal/store/postgres/jobs_integration_test.go`):

| Query | Plan Highlights | Execution Time | Buffers |
|---|---|---:|---|
| `CreateJob_unnest_1000` | `Insert on tasks` <- `Function Scan on t` (`1,000` rows in `6.703 ms`) + `tasks_job_id_fkey` trigger (`30.791 ms`) | `93.165 ms` | `shared hit=7142 dirtied=37 written=37` |
| `GetJobProgress_1000` | `HashAggregate` + `Nested Loop Left Join` | `2.680 ms` | `shared hit=59` |
| `ListJobTasks_unfiltered_page1` | `Merge Append` (`LIMIT 201`) over 5 `tasks_job_status_idx` branches | `1.464 ms` | `shared hit=38` |
| `ListJobTasks_unfiltered_page1` *(50-job / 50,000-row table)* | `Merge Append` (`LIMIT 201`) over 5 `tasks_job_status_idx` branches | `1.071 ms` | `shared hit=219` |
| `ListJobTasks_unfiltered_page2_cursor` | `Merge Append` (`LIMIT 201`, `id > cursor`) | `0.513 ms` | `shared hit=15` |
| `ListJobTasks_filtered_queued_cursor` | `Index Scan` on `tasks_job_status_idx` | `0.302 ms` | `shared hit=7` |

---

## Phase 03 22-Step Outage & `pg_ctl` Restart Timings (`flowcore.exe` + PG `18.6`)

- `pg_ctl stop` outage detection (`/health/ready` -> `503 database_unavailable`): `2.4145s`
- `pg_ctl start` recovery (`/health/ready` -> `200 ready`): `1.2421s` (`149.80 ms` probe recovery once PostgreSQL accepted connections)
- Persistence verified across `flowcore.exe` restart and PostgreSQL outage (`1,000` queued tasks intact, post-recovery replay `200`, `0` leaked `pg_stat_activity` sessions on shutdown).

---

## Phase 02 Section 27 Connectivity & Readiness Baseline (`feat/database-connectivity`)

Measured on the same hardware (`windows/amd64`, Go `1.27.4`, PG `18.6`, `MaxConns=10`, `MinConns=0`):

- Store `conn_establish` (`20x`): `65.73 ms/op` (`p50 = 46.36 ms`, `p95 = 153.7 ms`, `116,351 B/op`, `488 allocs/op`)
- Store `readiness_check` (`200x`): `0.894 ms/op` (`p50 = 0.654 ms`, `p95 = 1.663 ms`, `22,508 B/op`, `86 allocs/op`)
- Store `pool_acquire_release` (`200x`): `216.0 ns/op` (`11 B/op`, `0 allocs/op`)
- `/health/live` HTTP (`200` reqs): `p50 = 0.902 ms`, `p95 = 1.682 ms`, `max = 3.11 ms`
- `/health/ready` HTTP (`200` reqs): `p50 = 1.949 ms`, `p95 = 3.308 ms`, `max = 5.061 ms`

## Unimplemented Benchmarks (Deferred to Phase 04+)

- `SKIP LOCKED` task claim latency (`POST /v1/workers/claim`), lease heartbeat/renewal overhead, expired-lease recovery latency, and end-to-end 100 / 1,000 / 10,000 / 100,000-task worker execution throughput remain **not implemented and not measured**.
