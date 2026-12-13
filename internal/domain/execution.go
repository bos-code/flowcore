package domain

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// AttemptOutcome is the persisted outcome of one task attempt, matching
// flowcore.task_attempts.outcome in migrations/0001_execution.sql.
type AttemptOutcome string

const (
	AttemptOutcomeRunning          AttemptOutcome = "running"
	AttemptOutcomeSucceeded        AttemptOutcome = "succeeded"
	AttemptOutcomeRetryableFailure AttemptOutcome = "retryable_failure"
	AttemptOutcomePermanentFailure AttemptOutcome = "permanent_failure"
	AttemptOutcomeLeaseExpired     AttemptOutcome = "lease_expired"
)

// IsValidAttemptOutcome reports whether s is a recognized persisted attempt outcome.
func IsValidAttemptOutcome(s string) bool {
	switch AttemptOutcome(s) {
	case AttemptOutcomeRunning, AttemptOutcomeSucceeded, AttemptOutcomeRetryableFailure,
		AttemptOutcomePermanentFailure, AttemptOutcomeLeaseExpired:
		return true
	default:
		return false
	}
}

// IsFailure reports whether the outcome may carry error_code / error_message
// (CHECK task_attempts_error_only_on_failure in 0002).
func (o AttemptOutcome) IsFailure() bool {
	return o == AttemptOutcomeRetryableFailure || o == AttemptOutcomePermanentFailure || o == AttemptOutcomeLeaseExpired
}

// Field limits shared by the API and the 0002 constraints.
const (
	MaxWorkerIDBytes     = 128
	MaxErrorCodeBytes    = 64
	MaxErrorMessageBytes = 1024
)

// Error codes the engine writes itself (PHASE_04.md §6.6, §8).
const (
	ErrorCodeLeaseExpired   = "lease_expired"
	ErrorCodeHandlerPanic   = "handler_panic"
	ErrorCodeWorkerShutdown = "worker_shutdown"
	ErrorCodeResultTooLarge = "result_too_large"
)

// ValidateWorkerID trims and validates an informational worker identifier:
// 1..128 bytes of UTF-8 text with no ASCII control characters.
func ValidateWorkerID(raw string) (string, error) {
	if err := validateTextSafe("worker_id", raw); err != nil {
		return "", err
	}
	id := strings.TrimSpace(raw)
	if id == "" {
		return "", &ValidationError{Field: "worker_id", Code: "invalid_worker_id", Message: "worker_id is required"}
	}
	if len(id) > MaxWorkerIDBytes {
		return "", &ValidationError{Field: "worker_id", Code: "invalid_worker_id",
			Message: fmt.Sprintf("worker_id length (%d bytes) exceeds maximum of %d bytes", len(id), MaxWorkerIDBytes)}
	}
	return id, nil
}

// ValidateErrorCode validates a machine-readable failure code: 1..64 bytes of
// lowercase ASCII letters, digits, '_', '.' or '-'.
func ValidateErrorCode(code string) error {
	if code == "" || len(code) > MaxErrorCodeBytes {
		return &ValidationError{Field: "error_code", Code: "invalid_error_code",
			Message: fmt.Sprintf("error_code must be 1 to %d bytes", MaxErrorCodeBytes)}
	}
	for i := 0; i < len(code); i++ {
		c := code[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '.' && c != '-' {
			return &ValidationError{Field: "error_code", Code: "invalid_error_code",
				Message: "error_code may contain only lowercase letters, digits, '_', '.' and '-'"}
		}
	}
	return nil
}

// ValidateErrorMessage validates a handler-written failure summary of at most
// maxBytes bytes of UTF-8 text with no ASCII control characters.
func ValidateErrorMessage(msg string, maxBytes int) error {
	if err := validateTextSafe("error_message", msg); err != nil {
		return err
	}
	if len(msg) > maxBytes {
		return &ValidationError{Field: "error_message", Code: "error_message_too_long",
			Message: fmt.Sprintf("error_message length (%d bytes) exceeds maximum of %d bytes", len(msg), maxBytes)}
	}
	return nil
}

// BackoffPolicy is the capped exponential retry policy (decision D6).
type BackoffPolicy struct {
	Base time.Duration
	Cap  time.Duration
}

// RandSource draws a uniform integer in [0, n). *math/rand/v2.Rand satisfies
// it; tests inject a deterministic source.
type RandSource interface {
	Int64N(n int64) int64
}

// BackoffCeiling returns min(Cap, Base*2^(failedAttempt-1)) for failedAttempt >= 1,
// without overflow. It returns 0 for failedAttempt < 1 or a non-positive Base.
func BackoffCeiling(failedAttempt int, p BackoffPolicy) time.Duration {
	if failedAttempt < 1 || p.Base <= 0 || p.Cap <= 0 {
		return 0
	}
	d := p.Base
	for i := 1; i < failedAttempt; i++ {
		if d >= p.Cap/2 {
			return p.Cap
		}
		d *= 2
	}
	if d > p.Cap {
		return p.Cap
	}
	return d
}

// Backoff returns the full-jitter retry delay after failedAttempt: a uniform
// duration in [0, BackoffCeiling(failedAttempt, p)]. The delay is passed to
// PostgreSQL as an interval; next_run_at is always computed on the DB clock.
func Backoff(failedAttempt int, p BackoffPolicy, rng RandSource) time.Duration {
	ceiling := BackoffCeiling(failedAttempt, p)
	if ceiling <= 0 || rng == nil {
		return ceiling
	}
	if int64(ceiling) == math.MaxInt64 {
		return time.Duration(rng.Int64N(math.MaxInt64))
	}
	return time.Duration(rng.Int64N(int64(ceiling) + 1))
}

// ClaimedTask is one task leased to a worker by a claim (PHASE_04.md §5.1).
// LeaseToken is a bearer capability: return it only to the claiming worker.
type ClaimedTask struct {
	TaskID         UUID
	JobID          UUID
	TaskType       string
	Payload        []byte
	Attempt        int
	MaxAttempts    int
	LeaseToken     UUID
	LeaseExpiresAt time.Time
}

// AckOutcome is the result of a complete or fail acknowledgement.
// NextRunAt is set only when the task is waiting for a retry.
type AckOutcome struct {
	Status    TaskState
	Attempt   int
	NextRunAt *time.Time
	Replayed  bool
}

// TaskAttempt is one row of a task's attempt history. It never carries the token.
type TaskAttempt struct {
	Attempt        int
	WorkerID       string
	Outcome        AttemptOutcome
	StartedAt      time.Time
	FinishedAt     *time.Time
	HeartbeatAt    *time.Time
	LeaseExpiresAt *time.Time
	ErrorCode      string
	ErrorMessage   string
}

// MaxClaimTaskTypes bounds the task_types list of one claim request.
const MaxClaimTaskTypes = 32

// ValidateClaimTaskTypes applies the submission task-type rules to each entry
// of a claim request and requires 1..MaxClaimTaskTypes distinct types.
func ValidateClaimTaskTypes(raw []string, maxTypeBytes int) ([]string, error) {
	if len(raw) == 0 || len(raw) > MaxClaimTaskTypes {
		return nil, &ValidationError{Field: "task_types", Code: "invalid_task_types",
			Message: fmt.Sprintf("task_types must list 1 to %d task types", MaxClaimTaskTypes)}
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for i, r := range raw {
		tt, err := validateTaskType(i, r, maxTypeBytes)
		if err != nil {
			var ve *ValidationError
			if errors.As(err, &ve) {
				ve.Field = fmt.Sprintf("task_types[%d]", i)
			}
			return nil, err
		}
		if seen[tt] {
			return nil, &ValidationError{Field: fmt.Sprintf("task_types[%d]", i), Code: "duplicate_task_type",
				Message: "task_types must be distinct"}
		}
		seen[tt] = true
		out = append(out, tt)
	}
	return out, nil
}
