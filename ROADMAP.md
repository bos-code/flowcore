# Roadmap

Dates are targets, not promises.

| Milestone | Scope | Target |
|---|---|---|
| M00 | Scaffold and development setup | November 30 |
| M01 | Durable job execution and recovery | Functional acceptance passed in CI and on the owner’s Mac; Phase 04 closeout pending |
| M02 | Batch processing, cancellation, failure testing | Week 2 |
| M03 | Workflow dependencies and Go SDK | Week 3 |
| M04 | TypeScript integration and local pilot | Week 4 |
| M05 | Scheduling, security and operational readiness | Week 5 |
| M06 | Representative workload benchmarks and fault testing, growing to 1,000,000 tasks | Target; Phase 04 is the synthetic baseline |
| M07 | Public alpha | After reliability and distribution gates |

M01 requires two independent workers, 1,000 synthetic tasks, retries, crash/restart recovery, stale-attempt rejection and independent reconciliation of outcomes and idempotent effects. No dashboard or production deployment is required.


## Capacity goal: 1,000,000 tasks

The target is to accept and reconcile **1,000,000 tasks across bounded jobs** during one sustained qualification run on documented hardware. It is not a one-job or one-request limit, and it is not a current capacity claim. Keep payload and per-job limits. At 500 tasks per job, the full run represents 2,000 jobs.

Validate in stages: 10,000 → 50,000 → 100,000 → 250,000 → 1,000,000. At each step, independently reconcile every accepted task to a terminal outcome, verify no duplicate writes for an idempotent test handler, and exercise worker restart, coordinator restart and a database interruption. Include both a synthetic baseline and a representative workload; report concurrency, payload size, sustained completion rate, queue delay, p95/p99, recovery time, memory, pool usage, and database/WAL growth. Run a small producer alongside the bulk load and report how long its tasks wait. Fix the first measured bottleneck before moving up.

The Phase 04 benchmark measures worker completion through 10,000 synthetic tasks and claim latency around a 50,000-task backlog. It does not execute the 50,000 backlog or validate the 1,000,000-task target.
