# Status — December 13, 2026

This file is the single authoritative status record. Other documents link here instead of restating merge or CI state.

## Merged on `main`

| Phase | Scope | PR | Merge commit | Pre-merge CI |
|---|---|---|---|---|
| 00 | Repository scaffold | #1 | `c58193e` | passed |
| 01 | PostgreSQL schema & transactional migrations | #26 | `61744fb` (2026-12-13) | run `47243796444` passed |
| 02 | Pool connectivity, readiness, graceful shutdown | #27 | `78380f9` (2026-12-13) | run `48034570204` passed |
| 03 | Durable job submission, idempotency, progress, task pagination | #28 | `cb4eec7` (2026-12-13) | run `48322542180` passed (all three jobs, 2026-12-09) |
| 04 Stage 0 | Go 1.27.5, pinned `govulncheck`, Phase 04 plan | #29 | `b3a5e2e` (2026-12-13) | runs on `ecf2334` passed (all three jobs) |
| 04 P1 | Migration `0002`, execution config, attempt outcomes, backoff | #30 | `1d2fac8` (2026-12-13) | runs on `8bc004c` passed (all three jobs) |

The tree at `cb4eec7` is identical to the PR #28 head `a6b9ba2`.

## Post-merge CI

- Run `49068672334` (merge of #26): passed.
- Runs `49068738213` (merge of #27) and `49068948534` (merge of #28): **failed**. In `49068738213`, `verify (ubuntu-latest)` failed with `govulncheck` reporting reachable Go standard-library `net/http` / HTTP/2 vulnerabilities in Go `1.27.4`; `verify (windows-latest)` was cancelled by fail-fast. Recorded as defect `CI-001`.
- Fix (Phase 04 Stage 0): Go `1.27.5` (security release of 2026-12-08) in `go.mod` and CI, and `govulncheck` pinned to `v1.11.0` instead of `@latest`. Merged as #29 (`b3a5e2e`).
- Run `49073501754` (merge of #29): **passed** on `main` (`verify (ubuntu-latest)` incl. `govulncheck`, `verify (windows-latest)`, `PostgreSQL integration`). `CI-001` closed.
- Run `49075431148` (merge of #30): **passed** on `main` (all three jobs).

## Implemented and tested

- Schema `0001_execution.sql`, transactional `psql` migration runner with advisory lock and checksum ledger.
- `pgxpool` store, Option B non-blocking startup, `/health/live`, `/health/ready` with schema/privilege/ledger verification, ordered graceful shutdown.
- `POST /v1/jobs` (commit-before-ack, concurrency-safe idempotency), `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks` (keyset pagination).

## In progress

- Phase 04 P2 (`feat/phase04-store-execution`, PR #31, merged as `1e58973`): store claim, heartbeat, complete, fail, sweep and attempt listing with integration and concurrency tests.
- Phase 04 P3 (`feat/phase04-worker-api`, PR #32, merged as `ed436cc`): worker HTTP endpoints behind a shared bearer token.
- Phase 04 P4 (`feat/phase04-engine-sweeper`, PR #33, merged as `d19b4e0`): expired-lease sweeper in `cmd/flowcore` with ordered shutdown.
- Phase 04 P5 (`feat/phase04-go-sdk-worker`, PR #34, merged as `963e42c`): Go worker SDK and `cmd/worker` with synthetic handlers.
- Phase 04 P6 (`test/phase04-m01-acceptance`): M01 crash-recovery acceptance in CI (three runs per CI job), F5 ack-outage and F9 clock-skew tests, fault-to-test map in [TEST_PLAN.md](TEST_PLAN.md).

## Not implemented

Phase 04 P7: worker throughput benchmarks and closing docs. The M01 gate also needs one run on the owner's machine (`scripts/phase04-m01.sh`); that run has not happened yet.

## Known test-environment requirement

Store integration test `TestPhase03_CreateJobAtomic100And1000Tasks` uses `max(bytea)`, which exists only in PostgreSQL 18+. Integration tests therefore require PostgreSQL 18 (CI uses `postgres:18.7`). Recorded as `TEST-001`.
