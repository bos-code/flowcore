# Execution model (proposal)

A job groups tasks; a task has a stable ID and one or more attempts. Task states: queued, running, retry_wait, succeeded, failed. A retry becomes eligible only when next_run_at is reached. Claim and attempt creation occur in one transaction. Claim increments attempt count and returns a new fencing token. Heartbeat, complete and fail require matching active token and unexpired lease; expired leases transition to retry_wait or failed if exhausted. Repeated acknowledgments should return the recorded outcome for the same attempt, not mutate it.

Proposed initial policy: 30s lease, 10s heartbeat, 3 total attempts, exponential backoff with jitter capped at 60s, configurable and measured. Cancellation and timeouts require separate semantics before implementation. Job outcomes distinguish success, all failures and partial failure.
