package domain

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/bos-code/flowcore/internal/config"
)

// NormalizeAndValidateSubmission validates an incoming job submission against limits,
// normalizes its idempotency key and JSON task payloads, assigns monotonic UUIDv7
// identifiers, and computes the deterministic request fingerprint.
func NormalizeAndValidateSubmission(raw RawJobSubmission, limits config.LimitsConfig) (JobSubmission, error) {
	if err := limits.Validate(); err != nil {
		return JobSubmission{}, err
	}

	idempotencyKey, err := validateIdempotencyKey(raw.HeaderKey, raw.IdempotencyKey, limits.MaxIdempotencyKeyBytes)
	if err != nil {
		return JobSubmission{}, err
	}

	if len(raw.Tasks) == 0 {
		return JobSubmission{}, &ValidationError{
			Field:   "tasks",
			Code:    "empty_tasks",
			Message: "at least one task is required",
		}
	}
	if len(raw.Tasks) > limits.MaxTasksPerJob {
		return JobSubmission{}, &ValidationError{
			Field:   "tasks",
			Code:    "too_many_tasks",
			Message: fmt.Sprintf("task count %d exceeds maximum of %d", len(raw.Tasks), limits.MaxTasksPerJob),
		}
	}

	tasks := make([]TaskSpec, len(raw.Tasks))
	for i, input := range raw.Tasks {
		taskType, err := validateTaskType(i, input.Type, limits.MaxTaskTypeBytes)
		if err != nil {
			return JobSubmission{}, err
		}

		maxAttempts := DefaultTaskMaxAttempts
		if input.MaxAttempts != nil {
			maxAttempts = *input.MaxAttempts
			if maxAttempts < MinTaskMaxAttempts || maxAttempts > MaxTaskMaxAttempts {
				return JobSubmission{}, &ValidationError{
					Field:   fmt.Sprintf("tasks[%d].max_attempts", i),
					Code:    "invalid_max_attempts",
					Message: fmt.Sprintf("max_attempts must be between %d and %d", MinTaskMaxAttempts, MaxTaskMaxAttempts),
				}
			}
		}

		canonical, err := CanonicalizeJSON(input.Payload)
		if err != nil {
			return JobSubmission{}, &ValidationError{
				Field:   fmt.Sprintf("tasks[%d].payload", i),
				Code:    "invalid_payload",
				Message: err.Error(),
			}
		}

		// Check PostgreSQL jsonb::text byte length (with single-space formatting after
		// ',' and ':') so accepted payloads never violate CHECK (octet_length(payload::text) <= 65536).
		pgTextBytes := EstimatePGJSONBTextBytes(canonical)
		if pgTextBytes > limits.MaxTaskPayloadBytes {
			return JobSubmission{}, &ValidationError{
				Field: fmt.Sprintf("tasks[%d].payload", i),
				Code:  "payload_too_large",
				Message: fmt.Sprintf(
					"normalized JSONB text size (%d bytes) exceeds maximum of %d bytes",
					pgTextBytes, limits.MaxTaskPayloadBytes,
				),
			}
		}

		tasks[i] = TaskSpec{
			Type:             taskType,
			CanonicalPayload: canonical,
			MaxAttempts:      maxAttempts,
		}
	}

	jobID, err := NewUUIDv7()
	if err != nil {
		return JobSubmission{}, fmt.Errorf("generate job UUIDv7: %w", err)
	}
	taskIDs, err := NewBatchUUIDv7(len(tasks))
	if err != nil {
		return JobSubmission{}, fmt.Errorf("generate task UUIDv7 batch: %w", err)
	}
	for i := range tasks {
		tasks[i].ID = taskIDs[i]
	}

	requestHash := ComputeRequestFingerprint(idempotencyKey, tasks)
	return JobSubmission{
		ID:             jobID,
		IdempotencyKey: idempotencyKey,
		RequestHash:    requestHash,
		Tasks:          tasks,
	}, nil
}

// ValidateTaskListQuery validates and normalizes query parameters for listing
// tasks within a job.
func ValidateTaskListQuery(rawJobID, rawStatus, rawCursor, rawLimit string, limits config.LimitsConfig) (TaskListQuery, error) {
	if err := limits.Validate(); err != nil {
		return TaskListQuery{}, err
	}

	jobID, err := ParseUUID(rawJobID)
	if err != nil {
		return TaskListQuery{}, &ValidationError{
			Field:   "job_id",
			Code:    "invalid_job_id",
			Message: "job_id must be a valid canonical UUID",
		}
	}

	var statusPtr *TaskState
	if rawStatus != "" {
		if !IsValidTaskState(rawStatus) {
			return TaskListQuery{}, &ValidationError{
				Field:   "status",
				Code:    "invalid_status",
				Message: "status must be one of queued, running, retry_wait, succeeded, failed",
			}
		}
		st := TaskState(rawStatus)
		statusPtr = &st
	}

	var cursorPtr *UUID
	if rawCursor != "" {
		cursor, err := ParseUUID(rawCursor)
		if err != nil {
			return TaskListQuery{}, &ValidationError{
				Field:   "cursor",
				Code:    "invalid_cursor",
				Message: "cursor must be a valid canonical UUID",
			}
		}
		cursorPtr = &cursor
	}

	limit := limits.DefaultPageLimit
	if rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed < 1 || parsed > limits.MaxPageLimit {
			return TaskListQuery{}, &ValidationError{
				Field:   "limit",
				Code:    "invalid_limit",
				Message: fmt.Sprintf("limit must be an integer between 1 and %d", limits.MaxPageLimit),
			}
		}
		limit = parsed
	}

	return TaskListQuery{
		JobID:  jobID,
		Status: statusPtr,
		Cursor: cursorPtr,
		Limit:  limit,
	}, nil
}

func validateIdempotencyKey(rawHeader, rawBody string, maxBytes int) (string, error) {
	if err := validateTextSafe("idempotency_key", rawHeader); err != nil {
		return "", err
	}
	if err := validateTextSafe("idempotency_key", rawBody); err != nil {
		return "", err
	}

	header := strings.TrimSpace(rawHeader)
	body := strings.TrimSpace(rawBody)

	if header != "" && body != "" && header != body {
		return "", &ValidationError{
			Field:   "idempotency_key",
			Code:    "ambiguous_idempotency_key",
			Message: "Idempotency-Key header and idempotency_key body field must match",
		}
	}

	key := body
	if key == "" {
		key = header
	}
	if key == "" {
		return "", &ValidationError{
			Field:   "idempotency_key",
			Code:    "missing_idempotency_key",
			Message: "idempotency_key is required",
		}
	}
	if len(key) > maxBytes {
		return "", &ValidationError{
			Field:   "idempotency_key",
			Code:    "idempotency_key_too_long",
			Message: fmt.Sprintf("idempotency_key length (%d bytes) exceeds maximum of %d bytes", len(key), maxBytes),
		}
	}
	return key, nil
}

func validateTaskType(index int, raw string, maxBytes int) (string, error) {
	field := fmt.Sprintf("tasks[%d].type", index)
	if err := validateTextSafe(field, raw); err != nil {
		return "", err
	}

	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", &ValidationError{
			Field:   field,
			Code:    "missing_task_type",
			Message: "task type is required",
		}
	}
	if len(trimmed) > maxBytes {
		return "", &ValidationError{
			Field:   field,
			Code:    "task_type_too_long",
			Message: fmt.Sprintf("task type length (%d bytes) exceeds maximum of %d bytes", len(trimmed), maxBytes),
		}
	}
	return trimmed, nil
}

func validateTextSafe(field, s string) error {
	if !utf8.ValidString(s) {
		return &ValidationError{
			Field:   field,
			Code:    "invalid_utf8",
			Message: field + " must be valid UTF-8",
		}
	}
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return &ValidationError{
				Field:   field,
				Code:    "control_characters",
				Message: field + " must not contain ASCII control characters",
			}
		}
	}
	return nil
}
