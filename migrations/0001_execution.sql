CREATE TABLE flowcore.jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key text NOT NULL UNIQUE CHECK (octet_length(idempotency_key) BETWEEN 1 AND 256 AND btrim(idempotency_key) <> ''),
    request_hash bytea NOT NULL CHECK (octet_length(request_hash) = 32),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp() CHECK (isfinite(created_at))
);
CREATE TABLE flowcore.tasks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id uuid NOT NULL REFERENCES flowcore.jobs(id),
    task_type text NOT NULL CHECK (octet_length(task_type) BETWEEN 1 AND 128 AND btrim(task_type) <> ''),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (octet_length(payload::text) <= 65536),
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued','running','retry_wait','succeeded','failed')),
    attempt_count integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL DEFAULT 3 CHECK (max_attempts BETWEEN 1 AND 100),
    next_run_at timestamptz DEFAULT statement_timestamp(),
    lease_token uuid,
    lease_expires_at timestamptz,
    finished_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp() CHECK (isfinite(created_at)),
    CHECK (attempt_count BETWEEN 0 AND max_attempts),
    CHECK ((status IN ('queued','retry_wait') AND next_run_at IS NOT NULL AND isfinite(next_run_at) AND attempt_count < max_attempts)
        OR (status NOT IN ('queued','retry_wait') AND next_run_at IS NULL)),
    CHECK (status <> 'retry_wait' OR attempt_count > 0),
    CHECK ((status = 'running' AND lease_token IS NOT NULL AND lease_expires_at IS NOT NULL AND isfinite(lease_expires_at) AND attempt_count > 0)
        OR (status <> 'running' AND lease_token IS NULL AND lease_expires_at IS NULL)),
    CHECK ((status IN ('succeeded','failed') AND finished_at IS NOT NULL AND isfinite(finished_at) AND finished_at >= created_at AND attempt_count > 0)
        OR (status NOT IN ('succeeded','failed') AND finished_at IS NULL))
);
CREATE TABLE flowcore.task_attempts (
    task_id uuid NOT NULL REFERENCES flowcore.tasks(id),
    attempt_number integer NOT NULL CHECK (attempt_number BETWEEN 1 AND 100),
    token uuid NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    worker_id text NOT NULL CHECK (octet_length(worker_id) BETWEEN 1 AND 128 AND btrim(worker_id) <> ''),
    outcome text NOT NULL DEFAULT 'running' CHECK (outcome IN ('running','succeeded','retryable_failure','permanent_failure','lease_expired')),
    started_at timestamptz NOT NULL DEFAULT statement_timestamp() CHECK (isfinite(started_at)),
    finished_at timestamptz,
    PRIMARY KEY (task_id, attempt_number),
    UNIQUE (task_id, attempt_number, token),
    CHECK ((outcome = 'running' AND finished_at IS NULL)
        OR (outcome <> 'running' AND finished_at IS NOT NULL AND isfinite(finished_at) AND finished_at >= started_at))
);
ALTER TABLE flowcore.tasks ADD CONSTRAINT task_current_attempt_fk
    FOREIGN KEY (id, attempt_count, lease_token)
    REFERENCES flowcore.task_attempts(task_id, attempt_number, token)
    DEFERRABLE INITIALLY DEFERRED;
CREATE UNIQUE INDEX task_attempts_one_running_idx ON flowcore.task_attempts(task_id) WHERE outcome = 'running';
CREATE INDEX tasks_job_status_idx ON flowcore.tasks(job_id, status, id);
CREATE INDEX tasks_claim_idx ON flowcore.tasks(task_type, next_run_at, id) WHERE status IN ('queued','retry_wait');
CREATE INDEX tasks_expired_lease_idx ON flowcore.tasks(lease_expires_at, id) WHERE status = 'running';
