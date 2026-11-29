# Decision register

| ADR | Decision | Status |
|---|---|---|
| 001 | Go core, single module | Established |
| 002 | PostgreSQL as durable source of truth | Proposed baseline |
| 003 | At-least-once execution, idempotent external effects | Established |
| 004 | REST JSON first | Proposed |
| 005 | Independent workers | Proposed |
| 006 | Transactional claims using SKIP LOCKED | Proposed |
| 007 | Derive progress from task states | Proposed |
| 008 | Database-authoritative lease clock and fencing | Proposed |
| 009 | Large inputs owned by application | Established |
| 010 | Loopback-only unauthenticated prototype | Established |
| 011 | Apache-2.0 recommended; owner decision pending | Open |
| 012 | Product differentiation | Open |
| 013 | Distributed deployment | Deferred |
| 014 | Retry/timeout defaults | Experimental |

Record rationale, alternatives, invariants and verification evidence before changing a decision. No extra infrastructure without measured need.
