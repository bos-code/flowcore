# Status — December 13, 2026

This file is the single authoritative status record. Other documents link here instead of restating merge or CI state.

## Merged on `main`

| Phase | Scope | PR | Merge commit | Pre-merge CI |
|---|---|---|---|---|
| 00 | Repository scaffold | #1 | `c58193e` | passed |
| 01 | PostgreSQL schema & transactional migrations | #26 | `61744fb` (2026-12-13) | run `47243796444` passed |
| 02 | Pool connectivity, readiness, graceful shutdown | #27 | `78380f9` (2026-12-13) | run `48034570204` passed |
| 03 | Durable job submission, idempotency, progress, task pagination | #28 | `cb4eec7` (2026-12-13) | run `48322542180` passed (all three jobs, 2026-12-09) |

The tree at `cb4eec7` is identical to the PR #28 head `a6b9ba2`.

## Post-merge CI

- Run `49068672334` (merge of #26): passed.
- Runs `49068738213` (merge of #27) and `49068948534` (merge of #28): **failed**. In `49068738213`, `verify (ubuntu-latest)` failed with `govulncheck` reporting reachable Go standard-library `net/http` / HTTP/2 vulnerabilities in Go `1.27.4`; `verify (windows-latest)` was cancelled by fail-fast. Recorded as defect `CI-001`.
- Fix (Phase 04 Stage 0): Go `1.27.5` (security release of 2026-12-08) in `go.mod` and CI, and `govulncheck` pinned to `v1.11.0` instead of `@latest`. Update this section with the passing `main` run ID once CI is green.

## Implemented and tested

- Schema `0001_execution.sql`, transactional `psql` migration runner with advisory lock and checksum ledger.
- `pgxpool` store, Option B non-blocking startup, `/health/live`, `/health/ready` with schema/privilege/ledger verification, ordered graceful shutdown.
- `POST /v1/jobs` (commit-before-ack, concurrency-safe idempotency), `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/tasks` (keyset pagination).

## Not implemented

Worker task claiming, leases and heartbeats, fencing checks, retries, lease-expiry recovery, worker processes, Go SDK, and the two-worker / 1,000-task M01 acceptance gate. These are Phase 04: see [phases/PHASE_04.md](phases/PHASE_04.md).

## Known test-environment requirement

Store integration test `TestPhase03_CreateJobAtomic100And1000Tasks` uses `max(bytea)`, which exists only in PostgreSQL 18+. Integration tests therefore require PostgreSQL 18 (CI uses `postgres:18.7`). Recorded as `TEST-001`.
