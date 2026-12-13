package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/bos-code/flowcore/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Phase 04 execution sentinels. They are application outcomes, never readiness failures.
var (
	ErrTaskNotFound           = errors.New("task_not_found")
	ErrLeaseLost              = errors.New("lease_lost")
	ErrAttemptAlreadyFinished = errors.New("attempt_already_finished")
)

// Limits enforced by the store in addition to API validation.
const (
	MaxClaimBatch    = 256
	maxResultDBBytes = 65536
	maxTaskTypeBytes = 128 // tasks.task_type CHECK
)

// BackoffFunc returns the retry delay after failedAttempt (1-based).
// A nil BackoffFunc means no delay.
type BackoffFunc func(failedAttempt int) time.Duration

// ClaimParams describes one claim request.
type ClaimParams struct {
	WorkerID      string
	TaskTypes     []string
	MaxTasks      int
	LeaseDuration time.Duration
}

// FailParams describes a fail acknowledgement.
type FailParams struct {
	TaskID       domain.UUID
	LeaseToken   domain.UUID
	Retryable    bool
	ErrorCode    string
	ErrorMessage string
	// MaxErrorMessageBytes optionally lowers the message limit (0: 1024).
	MaxErrorMessageBytes int
	Backoff              BackoffFunc
}

// CompleteParams is the input to Complete.
type CompleteParams struct {
	TaskID     domain.UUID
	LeaseToken domain.UUID
	Result     []byte
	// MaxResultBytes optionally lowers the raw result limit (0: 65536).
	MaxResultBytes int
	Backoff        BackoffFunc
}

const (
	claimSQL = `
WITH picked AS (
  SELECT c.id FROM unnest($1::text[]) AS tt(task_type)
  CROSS JOIN LATERAL (
    SELECT id, next_run_at FROM flowcore.tasks
    WHERE status IN ('queued','retry_wait')
      AND task_type = tt.task_type
      AND next_run_at <= statement_timestamp()
    ORDER BY next_run_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
  ) c
  ORDER BY c.next_run_at, c.id
  LIMIT $2
), att AS (
  INSERT INTO flowcore.task_attempts (task_id, attempt_number, token, worker_id, lease_expires_at)
  SELECT t.id, t.attempt_count + 1, gen_random_uuid(), $3, clock_timestamp() + ($4::bigint * interval '1 millisecond')
  FROM flowcore.tasks t JOIN picked p ON p.id = t.id
  RETURNING task_id, attempt_number, token, lease_expires_at
)
UPDATE flowcore.tasks t
SET status = 'running', attempt_count = att.attempt_number, lease_token = att.token,
    lease_expires_at = att.lease_expires_at, next_run_at = NULL
FROM att WHERE t.id = att.task_id
RETURNING t.id, t.job_id, t.task_type, t.payload::text, t.attempt_count, t.max_attempts, t.lease_token, t.lease_expires_at`

	heartbeatSQL = `
WITH t AS (
  UPDATE flowcore.tasks
  SET lease_expires_at = clock_timestamp() + ($3::bigint * interval '1 millisecond')
  WHERE id = $1 AND status = 'running' AND lease_token = $2 AND lease_expires_at > clock_timestamp()
  RETURNING id, attempt_count, lease_token, lease_expires_at
)
UPDATE flowcore.task_attempts a
SET heartbeat_at = clock_timestamp(), lease_expires_at = t.lease_expires_at
FROM t WHERE a.task_id = t.id AND a.attempt_number = t.attempt_count AND a.token = t.lease_token
RETURNING t.lease_expires_at`

	taskExistsSQL = `SELECT EXISTS (SELECT 1 FROM flowcore.tasks WHERE id = $1)`

	lockTaskSQL = `
SELECT status, attempt_count, max_attempts, lease_token, next_run_at,
       (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp())
FROM flowcore.tasks WHERE id = $1 FOR UPDATE`

	attemptByTokenSQL = `
SELECT attempt_number, outcome FROM flowcore.task_attempts WHERE task_id = $1 AND token = $2`

	finishAttemptSQL = `
UPDATE flowcore.task_attempts
SET outcome = $3, finished_at = clock_timestamp(), error_code = $4, error_message = $5
WHERE task_id = $1 AND token = $2 AND outcome = 'running'`

	succeedTaskSQL = `
UPDATE flowcore.tasks
SET status = 'succeeded', finished_at = clock_timestamp(), result = $2::jsonb,
    lease_token = NULL, lease_expires_at = NULL
WHERE id = $1`

	retryTaskSQL = `
UPDATE flowcore.tasks
SET status = 'retry_wait', next_run_at = clock_timestamp() + ($2::bigint * interval '1 millisecond'),
    lease_token = NULL, lease_expires_at = NULL
WHERE id = $1
RETURNING next_run_at`

	failTaskSQL = `
UPDATE flowcore.tasks
SET status = 'failed', finished_at = clock_timestamp(), lease_token = NULL, lease_expires_at = NULL
WHERE id = $1`

	selectExpiredSQL = `
SELECT id, attempt_count, lease_token FROM flowcore.tasks
WHERE status = 'running' AND lease_expires_at < statement_timestamp()
ORDER BY lease_expires_at, id
LIMIT $1
FOR UPDATE SKIP LOCKED`

	expireAttemptsSQL = `
UPDATE flowcore.task_attempts a
SET outcome = 'lease_expired', finished_at = clock_timestamp(), error_code = 'lease_expired'
FROM unnest($1::uuid[], $2::uuid[]) AS x(task_id, token)
WHERE a.task_id = x.task_id AND a.token = x.token AND a.outcome = 'running'`

	expireTasksSQL = `
UPDATE flowcore.tasks t
SET status = CASE WHEN t.attempt_count < t.max_attempts THEN 'retry_wait' ELSE 'failed' END,
    next_run_at = CASE WHEN t.attempt_count < t.max_attempts
                       THEN clock_timestamp() + (x.delay_ms * interval '1 millisecond') END,
    finished_at = CASE WHEN t.attempt_count >= t.max_attempts THEN clock_timestamp() END,
    lease_token = NULL, lease_expires_at = NULL
FROM unnest($1::uuid[], $2::bigint[]) AS x(id, delay_ms)
WHERE t.id = x.id AND t.status = 'running'`

	listAttemptsSQL = `
SELECT attempt_number, worker_id, outcome, started_at, finished_at, heartbeat_at, lease_expires_at,
       coalesce(error_code, ''), coalesce(error_message, '')
FROM flowcore.task_attempts WHERE task_id = $1 ORDER BY attempt_number`
)

// ClaimTasks leases up to MaxTasks eligible tasks of the given types to one
// worker in a single transaction. Nothing is returned before COMMIT succeeds.
//
// Each task type is read through tasks_claim_idx with its own LIMIT, so a claim
// touches at most MaxTasks rows per type however large the backlog is. A single
// ORDER BY over all types would sort the whole backlog under FOR UPDATE. With
// several types, rows locked for one type but cut by the outer LIMIT stay locked
// (not claimed) until this short transaction ends; other claimers skip them.
// Eligibility uses statement_timestamp() so the bound can be an index condition.
func (s *Store) ClaimTasks(ctx context.Context, p ClaimParams) ([]domain.ClaimedTask, error) {
	const op = "claim_tasks"
	workerID, err := validateClaim(&p)
	if err != nil {
		return nil, err
	}
	var out []domain.ClaimedTask
	err = s.inExecTx(ctx, op, func(qCtx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(qCtx, claimSQL, p.TaskTypes, p.MaxTasks, workerID, ceilMillis(p.LeaseDuration))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var c domain.ClaimedTask
			var id, jobID, token pgtype.UUID
			var payload string
			var attempt, maxAttempts int32
			if err := rows.Scan(&id, &jobID, &c.TaskType, &payload, &attempt, &maxAttempts, &token, &c.LeaseExpiresAt); err != nil {
				return err
			}
			c.TaskID, c.JobID, c.LeaseToken = pgToUUID(id), pgToUUID(jobID), pgToUUID(token)
			c.Payload = []byte(payload)
			c.Attempt, c.MaxAttempts = int(attempt), int(maxAttempts)
			c.LeaseExpiresAt = c.LeaseExpiresAt.UTC()
			out = append(out, c)
		}
		return rows.Err()
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Heartbeat extends a live lease held by token. It returns ErrLeaseLost when
// the token is not current, the task is not running, or the lease has expired.
func (s *Store) Heartbeat(ctx context.Context, taskID, token domain.UUID, lease time.Duration) (time.Time, error) {
	const op = "heartbeat"
	if err := s.ready(op); err != nil {
		return time.Time{}, err
	}
	if taskID.IsZero() || token.IsZero() || lease <= 0 {
		return time.Time{}, &domain.ValidationError{Field: "lease_token", Code: "invalid_lease_token", Message: "task id, lease token and lease duration are required"}
	}
	var expires time.Time
	err := s.inExecTx(ctx, op, func(qCtx context.Context, tx pgx.Tx) error {
		err := tx.QueryRow(qCtx, heartbeatSQL, uuidToPG(taskID), uuidToPG(token), ceilMillis(lease)).Scan(&expires)
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		var exists bool
		if err := tx.QueryRow(qCtx, taskExistsSQL, uuidToPG(taskID)).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("postgres %s: %w", op, ErrTaskNotFound)
		}
		return fmt.Errorf("postgres %s: %w", op, ErrLeaseLost)
	})
	if err != nil {
		return time.Time{}, err
	}
	return expires.UTC(), nil
}

// CompleteTask marks the task succeeded when token holds its live lease.
// See ack for replay, late-ack and fencing rules.
func (s *Store) CompleteTask(ctx context.Context, taskID, token domain.UUID, result []byte, backoff BackoffFunc) (domain.AckOutcome, error) {
	return s.Complete(ctx, CompleteParams{TaskID: taskID, LeaseToken: token, Result: result, Backoff: backoff})
}

// Complete is CompleteTask with an optional caller limit on the raw result
// size (p.MaxResultBytes, 0 means the database limit). Like every body check,
// the limit applies only to a live lease, so a duplicate ack still replays.
func (s *Store) Complete(ctx context.Context, p CompleteParams) (domain.AckOutcome, error) {
	taskID, token, result := p.TaskID, p.LeaseToken, p.Result
	limit := maxResultDBBytes
	if p.MaxResultBytes > 0 && p.MaxResultBytes < limit {
		limit = p.MaxResultBytes
	}
	return s.ack(ctx, "complete_task", taskID, token, true, p.Backoff, func(qCtx context.Context, tx pgx.Tx, st lockedTask) (domain.AckOutcome, error) {
		if len(result) > 0 && !json.Valid(result) {
			return domain.AckOutcome{}, invalidResult()
		}
		if len(result) > limit {
			return domain.AckOutcome{}, resultTooLarge()
		}
		if err := execOne(qCtx, tx, finishAttemptSQL, uuidToPG(taskID), uuidToPG(token), string(domain.AttemptOutcomeSucceeded), nil, nil); err != nil {
			return domain.AckOutcome{}, err
		}
		var res any
		if len(result) > 0 {
			res = string(result)
		}
		if err := execOne(qCtx, tx, succeedTaskSQL, uuidToPG(taskID), res); err != nil {
			switch code := pgCode(err); {
			case code == "23514":
				return domain.AckOutcome{}, resultTooLarge()
			case strings.HasPrefix(code, "22"):
				// Valid JSON that jsonb cannot store, e.g. \u0000 or a number
				// out of numeric range.
				return domain.AckOutcome{}, invalidResult()
			}
			return domain.AckOutcome{}, err
		}
		return domain.AckOutcome{Status: domain.TaskStateSucceeded, Attempt: st.attempt}, nil
	})
}

// FailTask records a failed attempt. A retryable failure with attempts left
// moves the task to retry_wait after p.Backoff; otherwise the task fails.
func (s *Store) FailTask(ctx context.Context, p FailParams) (domain.AckOutcome, error) {
	outcome := domain.AttemptOutcomePermanentFailure
	if p.Retryable {
		outcome = domain.AttemptOutcomeRetryableFailure
	}
	var msg any
	if p.ErrorMessage != "" {
		msg = p.ErrorMessage
	}
	return s.ack(ctx, "fail_task", p.TaskID, p.LeaseToken, false, p.Backoff, func(qCtx context.Context, tx pgx.Tx, st lockedTask) (domain.AckOutcome, error) {
		if err := domain.ValidateErrorCode(p.ErrorCode); err != nil {
			return domain.AckOutcome{}, err
		}
		maxMsg := domain.MaxErrorMessageBytes
		if p.MaxErrorMessageBytes > 0 && p.MaxErrorMessageBytes < maxMsg {
			maxMsg = p.MaxErrorMessageBytes
		}
		if err := domain.ValidateErrorMessage(p.ErrorMessage, maxMsg); err != nil {
			return domain.AckOutcome{}, err
		}
		if err := execOne(qCtx, tx, finishAttemptSQL, uuidToPG(p.TaskID), uuidToPG(p.LeaseToken), string(outcome), p.ErrorCode, msg); err != nil {
			return domain.AckOutcome{}, err
		}
		if p.Retryable && st.attempt < st.maxAttempts {
			var next time.Time
			if err := tx.QueryRow(qCtx, retryTaskSQL, uuidToPG(p.TaskID), delayMillis(p.Backoff, st.attempt)).Scan(&next); err != nil {
				return domain.AckOutcome{}, err
			}
			next = next.UTC()
			return domain.AckOutcome{Status: domain.TaskStateRetryWait, Attempt: st.attempt, NextRunAt: &next}, nil
		}
		if err := execOne(qCtx, tx, failTaskSQL, uuidToPG(p.TaskID)); err != nil {
			return domain.AckOutcome{}, err
		}
		return domain.AckOutcome{Status: domain.TaskStateFailed, Attempt: st.attempt}, nil
	})
}

// SweepExpiredLeases recovers up to batch running tasks whose lease has expired:
// the attempt becomes lease_expired and the task moves to retry_wait or failed.
// SKIP LOCKED makes concurrent sweepers on several servers safe.
func (s *Store) SweepExpiredLeases(ctx context.Context, batch int, backoff BackoffFunc) (int, error) {
	const op = "sweep_expired_leases"
	if batch < 1 {
		return 0, &domain.ValidationError{Field: "batch", Code: "invalid_batch", Message: "sweep batch must be positive"}
	}
	recovered := 0
	err := s.inExecTx(ctx, op, func(qCtx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(qCtx, selectExpiredSQL, batch)
		if err != nil {
			return err
		}
		var ids, tokens []pgtype.UUID
		var delays []int64
		for rows.Next() {
			var id, token pgtype.UUID
			var attempt int32
			if err := rows.Scan(&id, &attempt, &token); err != nil {
				rows.Close()
				return err
			}
			ids, tokens = append(ids, id), append(tokens, token)
			delays = append(delays, delayMillis(backoff, int(attempt)))
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(ids) == 0 {
			return nil
		}
		n, err := expireLeases(qCtx, tx, ids, tokens, delays)
		recovered = n
		return err
	})
	if err != nil {
		return 0, err
	}
	return recovered, nil
}

// ListTaskAttempts returns a task's attempt history in attempt order, without tokens.
func (s *Store) ListTaskAttempts(ctx context.Context, taskID domain.UUID) ([]domain.TaskAttempt, error) {
	const op = "list_task_attempts"
	if err := s.ready(op); err != nil {
		return nil, err
	}
	if taskID.IsZero() {
		return nil, &domain.ValidationError{Field: "task_id", Code: "invalid_task_id", Message: "task_id must not be zero"}
	}
	out := []domain.TaskAttempt{}
	err := s.inExecTx(ctx, op, func(qCtx context.Context, tx pgx.Tx) error {
		rows, err := tx.Query(qCtx, listAttemptsSQL, uuidToPG(taskID))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var a domain.TaskAttempt
			var n int32
			var outcome string
			if err := rows.Scan(&n, &a.WorkerID, &outcome, &a.StartedAt, &a.FinishedAt, &a.HeartbeatAt, &a.LeaseExpiresAt, &a.ErrorCode, &a.ErrorMessage); err != nil {
				return err
			}
			a.Attempt, a.Outcome = int(n), domain.AttemptOutcome(outcome)
			a.StartedAt = a.StartedAt.UTC()
			utcPtr(a.FinishedAt)
			utcPtr(a.HeartbeatAt)
			utcPtr(a.LeaseExpiresAt)
			out = append(out, a)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if len(out) > 0 {
			return nil
		}
		var exists bool
		if err := tx.QueryRow(qCtx, taskExistsSQL, uuidToPG(taskID)).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return fmt.Errorf("postgres %s: %w", op, ErrTaskNotFound)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type lockedTask struct {
	status      string
	attempt     int
	maxAttempts int
	token       pgtype.UUID
	nextRunAt   *time.Time
	live        bool
}

type ackApply func(qCtx context.Context, tx pgx.Tx, st lockedTask) (domain.AckOutcome, error)

// ack runs one complete or fail acknowledgement in a single transaction
// (PHASE_04.md §6.5):
//   - live lease held by token: apply the transition;
//   - lease held by token but expired and not yet swept: recover the task,
//     COMMIT, then return ErrLeaseLost (decision D4);
//   - otherwise look the token up for this task only: the same outcome class
//     replays the recorded outcome with no writes; a different class returns
//     ErrAttemptAlreadyFinished; anything else returns ErrLeaseLost.
func (s *Store) ack(ctx context.Context, op string, taskID, token domain.UUID, complete bool, backoff BackoffFunc, apply ackApply) (domain.AckOutcome, error) {
	if taskID.IsZero() || token.IsZero() {
		return domain.AckOutcome{}, &domain.ValidationError{Field: "lease_token", Code: "invalid_lease_token", Message: "task id and lease token are required"}
	}
	var out domain.AckOutcome
	var leaseLost bool
	err := s.inExecTx(ctx, op, func(qCtx context.Context, tx pgx.Tx) error {
		var st lockedTask
		var attempt, maxAttempts int32
		err := tx.QueryRow(qCtx, lockTaskSQL, uuidToPG(taskID)).Scan(&st.status, &attempt, &maxAttempts, &st.token, &st.nextRunAt, &st.live)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("postgres %s: %w", op, ErrTaskNotFound)
		}
		if err != nil {
			return err
		}
		st.attempt, st.maxAttempts = int(attempt), int(maxAttempts)
		holds := st.status == string(domain.TaskStateRunning) && st.token.Valid && st.token.Bytes == [16]byte(token)
		if holds && st.live {
			out, err = apply(qCtx, tx, st)
			return err
		}
		if holds {
			_, err := expireLeases(qCtx, tx, []pgtype.UUID{uuidToPG(taskID)}, []pgtype.UUID{uuidToPG(token)},
				[]int64{delayMillis(backoff, st.attempt)})
			leaseLost = true
			return err
		}
		var n int32
		var outcome string
		err = tx.QueryRow(qCtx, attemptByTokenSQL, uuidToPG(taskID), uuidToPG(token)).Scan(&n, &outcome)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("postgres %s: %w", op, ErrLeaseLost)
		}
		if err != nil {
			return err
		}
		replay, ok := replayOutcome(domain.AttemptOutcome(outcome), int(n), complete, st)
		if !ok {
			switch domain.AttemptOutcome(outcome) {
			case domain.AttemptOutcomeRunning, domain.AttemptOutcomeLeaseExpired:
				return fmt.Errorf("postgres %s: %w", op, ErrLeaseLost)
			default:
				return fmt.Errorf("postgres %s: %w", op, ErrAttemptAlreadyFinished)
			}
		}
		out = replay
		return nil
	})
	if err != nil {
		return domain.AckOutcome{}, err
	}
	if leaseLost {
		return domain.AckOutcome{}, fmt.Errorf("postgres %s: %w", op, ErrLeaseLost)
	}
	return out, nil
}

// replayOutcome rebuilds the outcome of an already finished attempt when the
// repeated ack has the same outcome class. NextRunAt is returned only while
// that attempt's retry is still the task's pending retry; once the task has
// been claimed again the old schedule no longer describes anything the caller
// can act on, so it is null (the per-attempt delay is not stored).
func replayOutcome(outcome domain.AttemptOutcome, attempt int, complete bool, st lockedTask) (domain.AckOutcome, bool) {
	r := domain.AckOutcome{Attempt: attempt, Replayed: true}
	switch {
	case complete && outcome == domain.AttemptOutcomeSucceeded:
		r.Status = domain.TaskStateSucceeded
	case !complete && outcome == domain.AttemptOutcomePermanentFailure:
		r.Status = domain.TaskStateFailed
	case !complete && outcome == domain.AttemptOutcomeRetryableFailure:
		r.Status = domain.TaskStateFailed
		if attempt < st.maxAttempts {
			r.Status = domain.TaskStateRetryWait
			if st.status == string(domain.TaskStateRetryWait) && st.attempt == attempt && st.nextRunAt != nil {
				next := st.nextRunAt.UTC()
				r.NextRunAt = &next
			}
		}
	default:
		return domain.AckOutcome{}, false
	}
	return r, true
}

func expireLeases(ctx context.Context, tx pgx.Tx, ids, tokens []pgtype.UUID, delays []int64) (int, error) {
	if _, err := tx.Exec(ctx, expireAttemptsSQL, ids, tokens); err != nil {
		return 0, err
	}
	tag, err := tx.Exec(ctx, expireTasksSQL, ids, delays)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

// inExecTx runs fn in a READ COMMITTED transaction bounded by QueryTimeout on
// both the Go context and the server (SET LOCAL statement_timeout), and commits
// only if fn succeeds. Errors from fn that are not store sentinels are classified.
func (s *Store) inExecTx(ctx context.Context, op string, fn func(context.Context, pgx.Tx) error) error {
	if err := s.ready(op); err != nil {
		return err
	}
	qCtx, cancel := s.WithQueryTimeout(ctx)
	defer cancel()
	tx, err := s.pool.BeginTx(qCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return s.classify(op, err)
	}
	defer rollbackTx(tx)
	if timeout := s.Timeouts().Query; timeout > 0 {
		if _, err := tx.Exec(qCtx, `SELECT set_config('statement_timeout', $1, true)`, strconv.FormatInt(ceilMillis(timeout), 10)); err != nil {
			return s.classify(op, err)
		}
	}
	if err := fn(qCtx, tx); err != nil {
		return s.classify(op, err)
	}
	if err := tx.Commit(qCtx); err != nil {
		return s.classify(op, err)
	}
	return nil
}

func (s *Store) ready(op string) error {
	if s == nil || s.pool == nil || s.closed.Load() {
		return NewError(op, ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	return nil
}

// classify passes store sentinels and validation errors through and classifies
// everything else, reporting shutting_down once Close has begun.
func (s *Store) classify(op string, err error) error {
	var ve *domain.ValidationError
	if errors.Is(err, ErrTaskNotFound) || errors.Is(err, ErrLeaseLost) || errors.Is(err, ErrAttemptAlreadyFinished) || errors.As(err, &ve) {
		return err
	}
	var se *Error
	if errors.As(err, &se) {
		return err
	}
	if s.closed.Load() {
		return NewError(op, ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	return ClassifyError(op, err)
}

func validateClaim(p *ClaimParams) (string, error) {
	workerID, err := domain.ValidateWorkerID(p.WorkerID)
	if err != nil {
		return "", err
	}
	types, err := domain.ValidateClaimTaskTypes(p.TaskTypes, maxTaskTypeBytes)
	if err != nil {
		return "", err
	}
	p.TaskTypes = types
	if p.MaxTasks < 1 || p.MaxTasks > MaxClaimBatch {
		return "", &domain.ValidationError{Field: "max_tasks", Code: "invalid_max_tasks",
			Message: fmt.Sprintf("max_tasks must be between 1 and %d", MaxClaimBatch)}
	}
	if p.LeaseDuration < time.Millisecond {
		return "", &domain.ValidationError{Field: "lease_duration", Code: "invalid_lease_duration", Message: "lease duration must be positive"}
	}
	return workerID, nil
}

// ceilMillis converts a positive duration to whole milliseconds, rounding up,
// so a positive lease or timeout never becomes 0 (which PostgreSQL reads as
// "now" for a lease and "disabled" for statement_timeout).
func ceilMillis(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64((d + time.Millisecond - 1) / time.Millisecond)
}

func delayMillis(backoff BackoffFunc, failedAttempt int) int64 {
	if backoff == nil {
		return 0
	}
	d := backoff(failedAttempt)
	if d < 0 {
		return 0
	}
	return d.Milliseconds()
}

func execOne(ctx context.Context, tx pgx.Tx, sql string, args ...any) error {
	tag, err := tx.Exec(ctx, sql, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return fmt.Errorf("expected 1 row, got %d", tag.RowsAffected())
	}
	return nil
}

func pgCode(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

func invalidResult() error {
	return &domain.ValidationError{Field: "result", Code: "invalid_result", Message: "result must be JSON that PostgreSQL jsonb can store"}
}

func resultTooLarge() error {
	return &domain.ValidationError{Field: "result", Code: "result_too_large", Message: "result exceeds the maximum allowed size"}
}

func utcPtr(t *time.Time) {
	if t != nil {
		*t = t.UTC()
	}
}
