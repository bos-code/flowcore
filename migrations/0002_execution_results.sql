-- Phase 04 execution results. Every column is new and nullable with no
-- default, so ADD COLUMN is a catalog-only change with no table rewrite.
-- Every existing row has NULL in every new column, which satisfies every
-- constraint below, so they are added NOT VALID: PostgreSQL enforces them on
-- every INSERT and UPDATE from now on but skips the full-table validation scan
-- that would otherwise run under this migration's ACCESS EXCLUSIVE lock.
-- See docs/DATABASE.md "Phase 04 schema additions".
ALTER TABLE flowcore.task_attempts
    ADD COLUMN heartbeat_at timestamptz,
    ADD COLUMN lease_expires_at timestamptz,
    ADD COLUMN error_code text,
    ADD COLUMN error_message text,
    ADD CONSTRAINT task_attempts_heartbeat_at_finite
        CHECK (heartbeat_at IS NULL OR isfinite(heartbeat_at)) NOT VALID,
    ADD CONSTRAINT task_attempts_lease_expires_at_finite
        CHECK (lease_expires_at IS NULL OR isfinite(lease_expires_at)) NOT VALID,
    ADD CONSTRAINT task_attempts_error_code_length
        CHECK (error_code IS NULL OR octet_length(error_code) BETWEEN 1 AND 64) NOT VALID,
    ADD CONSTRAINT task_attempts_error_message_length
        CHECK (error_message IS NULL OR octet_length(error_message) <= 1024) NOT VALID,
    ADD CONSTRAINT task_attempts_error_only_on_failure
        CHECK ((error_code IS NULL AND error_message IS NULL)
            OR outcome IN ('retryable_failure','permanent_failure','lease_expired')) NOT VALID,
    ADD CONSTRAINT task_attempts_message_needs_code
        CHECK (error_message IS NULL OR error_code IS NOT NULL) NOT VALID;
ALTER TABLE flowcore.tasks
    ADD COLUMN result jsonb,
    ADD CONSTRAINT tasks_result_length
        CHECK (result IS NULL OR octet_length(result::text) <= 65536) NOT VALID,
    ADD CONSTRAINT tasks_result_only_on_success
        CHECK (result IS NULL OR status = 'succeeded') NOT VALID;
