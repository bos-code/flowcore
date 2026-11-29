# Research references

Use primary sources as design references, not evidence of FlowCore performance.

- [Go module layout](https://go.dev/doc/modules/layout): keep commands separate and implementation internal.
- [PostgreSQL SELECT and locking](https://www.postgresql.org/docs/current/sql-select.html): SKIP LOCKED is useful for queue-like consumers, not consistent general reads.
- [River](https://riverqueue.com/): evaluate transactional job queues and existing capabilities before differentiation claims.
- [Temporal](https://docs.temporal.io/): study durable execution semantics; avoid importing full complexity prematurely.
- [Inngest](https://www.inngest.com/docs): compare workflow and retry models.

Open research: canonical input hashing, indexes and query plans, lease fencing, failure injection, batch recovery, developer integration friction. Record experiments and citations in future ADRs.
