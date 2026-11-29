# Roadmap

Dates are targets, not promises.

| Milestone | Scope | Target |
|---|---|---|
| M00 | Scaffold and development setup | November 30 |
| M01 | Durable job execution and recovery | December 4, 2026 |
| M02 | Batch processing, cancellation, failure testing | Week 2 |
| M03 | Workflow dependencies and Go SDK | Week 3 |
| M04 | TypeScript integration and local pilot | Week 4 |
| M05 | Scheduling, security and operational readiness | Week 5 |
| M06 | Benchmarks and fault testing | Week 6+ |
| M07 | Public alpha | After reliability and distribution gates |

M01 requires two independent workers, 1,000 synthetic tasks, retries, crash/restart recovery, stale-attempt rejection and independent reconciliation of outcomes and idempotent effects. No dashboard or production deployment is required.
