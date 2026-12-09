package domain

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"
)

// TaskState represents the execution state of an individual task, matching
// flowcore.tasks.status in migrations/0001_execution.sql.
type TaskState string

const (
	TaskStateQueued    TaskState = "queued"
	TaskStateRunning   TaskState = "running"
	TaskStateRetryWait TaskState = "retry_wait"
	TaskStateSucceeded TaskState = "succeeded"
	TaskStateFailed    TaskState = "failed"
)

// IsValidTaskState reports whether s is a recognized persisted task state.
func IsValidTaskState(s string) bool {
	switch TaskState(s) {
	case TaskStateQueued, TaskStateRunning, TaskStateRetryWait, TaskStateSucceeded, TaskStateFailed:
		return true
	default:
		return false
	}
}

// JobStatus represents the aggregate execution status derived from a job's tasks.
type JobStatus string

const (
	JobStatusQueued          JobStatus = "queued"
	JobStatusRunning         JobStatus = "running"
	JobStatusSucceeded       JobStatus = "succeeded"
	JobStatusFailed          JobStatus = "failed"
	JobStatusPartiallyFailed JobStatus = "partially_failed"
)

const (
	// DefaultTaskMaxAttempts is the default retry budget per task, matching PostgreSQL DEFAULT 3.
	DefaultTaskMaxAttempts int32 = 3
	// MinTaskMaxAttempts is the minimum allowed max_attempts per task, matching PostgreSQL CHECK.
	MinTaskMaxAttempts int32 = 1
	// MaxTaskMaxAttempts is the maximum allowed max_attempts per task, matching PostgreSQL CHECK.
	MaxTaskMaxAttempts int32 = 100
)

// ErrValidation is the sentinel error wrapped by all ValidationError values.
var ErrValidation = errors.New("validation failed")

// ValidationError describes a single domain input validation failure with a
// structured field name, machine-readable code, and human-safe message.
type ValidationError struct {
	Field   string `json:"field"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Error returns a formatted validation error message.
func (e *ValidationError) Error() string {
	if e == nil {
		return ErrValidation.Error()
	}
	if e.Field != "" && e.Code != "" {
		return fmt.Sprintf("%s (%s): %s", e.Field, e.Code, e.Message)
	}
	if e.Field != "" {
		return fmt.Sprintf("%s: %s", e.Field, e.Message)
	}
	if e.Code != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return e.Message
}

// Unwrap allows errors.Is(err, ErrValidation).
func (e *ValidationError) Unwrap() error {
	return ErrValidation
}

// RawTaskInput is the unvalidated task payload submitted by an API caller.
type RawTaskInput struct {
	Type        string          `json:"type"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts *int32          `json:"max_attempts,omitempty"`
}

// RawJobSubmission is the unvalidated job creation request combining optional
// HTTP header idempotency key and JSON body fields.
type RawJobSubmission struct {
	IdempotencyKey string         `json:"idempotency_key"`
	HeaderKey      string         `json:"-"`
	Tasks          []RawTaskInput `json:"tasks"`
}

// TaskSpec is a validated, normalized task ready for persistence and fingerprinting.
type TaskSpec struct {
	ID               UUID   `json:"id"`
	Type             string `json:"type"`
	CanonicalPayload []byte `json:"canonical_payload"`
	MaxAttempts      int32  `json:"max_attempts"`
}

// JobSubmission is a validated, normalized job ready for transactional persistence.
type JobSubmission struct {
	ID             UUID       `json:"id"`
	IdempotencyKey string     `json:"idempotency_key"`
	RequestHash    [32]byte   `json:"request_hash"`
	Tasks          []TaskSpec `json:"tasks"`
}

// AcceptedJob is the durable acknowledgement returned after job creation or
// idempotent deduplication.
type AcceptedJob struct {
	JobID          UUID      `json:"job_id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Status         JobStatus `json:"status"`
	TaskCount      int       `json:"task_count"`
	Deduplicated   bool      `json:"deduplicated"`
	CreatedAt      time.Time `json:"created_at"`
}

// TaskCounts holds aggregate per-state task counts for a single job.
type TaskCounts struct {
	Total     int64 `json:"total"`
	Queued    int64 `json:"queued"`
	Running   int64 `json:"running"`
	RetryWait int64 `json:"retry_wait"`
	Succeeded int64 `json:"succeeded"`
	Failed    int64 `json:"failed"`
}

// JobProgress represents the status and task breakdown of a job.
type JobProgress struct {
	JobID           UUID       `json:"job_id"`
	IdempotencyKey  string     `json:"idempotency_key"`
	Status          JobStatus  `json:"status"`
	Counts          TaskCounts `json:"counts"`
	ProgressPercent float64    `json:"progress_percent"`
	CreatedAt       time.Time  `json:"created_at"`
}

// TaskSummary represents a single task item in paginated task list responses.
type TaskSummary struct {
	ID           UUID       `json:"id"`
	JobID        UUID       `json:"job_id"`
	TaskType     string     `json:"task_type"`
	Status       TaskState  `json:"status"`
	AttemptCount int32      `json:"attempt_count"`
	MaxAttempts  int32      `json:"max_attempts"`
	NextRunAt    *time.Time `json:"next_run_at,omitempty"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

// TaskListQuery holds validated pagination and filter parameters for listing tasks.
type TaskListQuery struct {
	JobID  UUID       `json:"job_id"`
	Status *TaskState `json:"status,omitempty"`
	Cursor *UUID      `json:"cursor,omitempty"`
	Limit  int        `json:"limit"`
}

// TasksPage holds a keyset-paginated slice of tasks for a job.
type TasksPage struct {
	JobID      UUID          `json:"job_id"`
	Tasks      []TaskSummary `json:"tasks"`
	NextCursor *UUID         `json:"next_cursor,omitempty"`
	HasMore    bool          `json:"has_more"`
}

// DeriveJobStatus computes the aggregate JobStatus from task counts.
func DeriveJobStatus(c TaskCounts) JobStatus {
	if c.Total <= 0 || c.Queued == c.Total {
		return JobStatusQueued
	}
	if c.Queued+c.Running+c.RetryWait > 0 {
		if c.Running > 0 || c.RetryWait > 0 || c.Succeeded > 0 || c.Failed > 0 {
			return JobStatusRunning
		}
		return JobStatusQueued
	}
	if c.Failed == 0 {
		return JobStatusSucceeded
	}
	if c.Succeeded == 0 {
		return JobStatusFailed
	}
	return JobStatusPartiallyFailed
}

// ComputeProgressPercent returns the percentage of terminal tasks (succeeded + failed)
// rounded to two decimal places and clamped to [0, 100].
func ComputeProgressPercent(c TaskCounts) float64 {
	if c.Total <= 0 {
		return 0
	}
	terminal := float64(c.Succeeded) + float64(c.Failed)
	if terminal <= 0 {
		return 0
	}
	if terminal >= float64(c.Total) {
		return 100
	}
	pct := math.Round(terminal*10000.0/float64(c.Total)) / 100.0
	if pct < 0 {
		return 0
	}
	if pct > 100 {
		return 100
	}
	return pct
}

// ValidateTaskCounts verifies that all counts are non-negative and their per-state
// sum equals Total without overflowing int64.
func ValidateTaskCounts(c TaskCounts) error {
	if c.Total < 0 || c.Queued < 0 || c.Running < 0 || c.RetryWait < 0 || c.Succeeded < 0 || c.Failed < 0 {
		return &ValidationError{
			Field:   "counts",
			Code:    "negative_task_counts",
			Message: "task counts must be non-negative",
		}
	}

	rem := c.Total
	for _, part := range []int64{c.Queued, c.Running, c.RetryWait, c.Succeeded} {
		if part > rem {
			return &ValidationError{
				Field:   "counts",
				Code:    "mismatched_task_counts",
				Message: "sum of task state counts does not equal total",
			}
		}
		rem -= part
	}
	if c.Failed != rem {
		return &ValidationError{
			Field:   "counts",
			Code:    "mismatched_task_counts",
			Message: "sum of task state counts does not equal total",
		}
	}
	return nil
}
