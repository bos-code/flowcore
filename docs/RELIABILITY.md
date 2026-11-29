# Reliability

At-least-once execution means a handler may run again after a crash or lost acknowledgment. Stable task IDs and application-side unique constraints/transactions prevent duplicate effects. A stale worker can continue executing externally after its lease expires; fencing only protects FlowCore state unless the application also enforces it. Test commit-before-ack explicitly.

Never acknowledge before durable commit. Temporary failures may retry with bounded backoff; permanent errors terminate. Use server/database clock for leases and reject stale updates. Recovery must survive process restarts without deleting the database volume. No claims about database disaster recovery or exactly-once effects.
