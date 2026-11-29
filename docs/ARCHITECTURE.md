# Architecture

Target: single Go module with independently running API server and workers. The server exclusively coordinates PostgreSQL job/task/attempt state. Workers claim registered task types over REST, renew leases and report results. Application handlers own business effects. Large input files stay in application-owned durable storage; pass references, not whole files.

Suggested packages when implemented: cmd/worker, internal/engine, internal/store/postgres, internal/worker, migrations, sdk/go, examples, tests/integration and tests/e2e. Add packages with actual responsibilities rather than empty directories.

Invariants: atomic acceptance of job and tasks; at most one currently valid claim per task; expired attempt cannot mutate state; retries bounded; terminal outcomes immutable; progress derived from a consistent persisted snapshot. No exactly-once claim. See decisions and execution model.
