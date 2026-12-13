ALTER TABLE flowcore.task_attempts
    ADD COLUMN heartbeat_at timestamptz CHECK (heartbeat_at IS NULL OR isfinite(heartbeat_at)),
    ADD COLUMN lease_expires_at timestamptz CHECK (lease_expires_at IS NULL OR isfinite(lease_expires_at)),
    ADD COLUMN error_code text CHECK (error_code IS NULL OR octet_length(error_code) BETWEEN 1 AND 64),
    ADD COLUMN error_message text CHECK (error_message IS NULL OR octet_length(error_message) <= 1024),
    ADD CONSTRAINT task_attempts_error_only_on_failure
        CHECK ((error_code IS NULL AND error_message IS NULL)
            OR outcome IN ('retryable_failure','permanent_failure','lease_expired')),
    ADD CONSTRAINT task_attempts_message_needs_code
        CHECK (error_message IS NULL OR error_code IS NOT NULL);
ALTER TABLE flowcore.tasks
    ADD COLUMN result jsonb CHECK (result IS NULL OR octet_length(result::text) <= 65536),
    ADD CONSTRAINT tasks_result_only_on_success CHECK (result IS NULL OR status = 'succeeded');
