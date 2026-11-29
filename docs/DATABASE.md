# Persistence (proposal)

jobs: stable ID, idempotency key and request fingerprint, creation time.
tasks: job FK, stable ID, registered task type, bounded payload/reference, status, attempts, next eligible time, lease deadline, current attempt token.
task_attempts: task FK, attempt number, worker identity, token, start/end time and outcome.

Define unique submission keys, foreign keys, state constraints and indexes on eligible work and lease expiry. Atomic claims use row locks with SKIP LOCKED and database time. No transaction remains open during handler execution. Same submission key with conflicting canonical input is rejected. Store attempt history and task transitions atomically. Migrations are not implemented; once deployed, use forward-only migrations.
