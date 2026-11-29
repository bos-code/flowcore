# Requirements — Week 1

All are planned unless separately verified. P0 is checkpoint critical.

| ID | Requirement | Priority |
|---|---|---|
| FC-001 | Reproducible local environment | P0 |
| FC-002 | PostgreSQL schema and migrations | P0 |
| FC-003 | Durable job submission | P0 |
| FC-004 | Submission idempotency | P0 |
| FC-005 | Atomic task claiming | P0 |
| FC-006 | Registered task handlers | P0 |
| FC-007 | Concurrent worker execution | P0 |
| FC-008 | Persistent execution results | P0 |
| FC-009 | Attempt history | P0 |
| FC-010 | Bounded retries | P0 |
| FC-011 | Leases and heartbeats | P0 |
| FC-012 | Expired lease recovery | P0 |
| FC-013 | Stale attempt rejection | P0 |
| FC-014 | Job status and progress | P0 |
| FC-015 | Server restart recovery | P0 |
| FC-016 | Idempotent test handler | P0 |
| FC-017 | Logs and health | P1 |
| FC-018 | Input validation and resource limits | P0 |
| FC-019 | Automated testing and CI | P0 |
| FC-020 | Reproducible performance measurements | P1 |
| FC-021 | Engineering documentation | P1 |

Trace acceptance to the test plan and issues. December 4 gate: two workers, 1,000 tasks, recoverable failures, restart, stale token rejection, independent persisted counts and duplicate-free test effects.
