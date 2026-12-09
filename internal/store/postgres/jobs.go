package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

const txRollbackTimeout = 2 * time.Second

var errRetryConcurrentIdempotency = errors.New("concurrent idempotency state changed")

const (
	insertJobSQL = `
		INSERT INTO flowcore.jobs (id, idempotency_key, request_hash)
		VALUES ($1, $2, $3)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id, created_at
	`

	batchInsertTasksSQL = `
		INSERT INTO flowcore.tasks (id, job_id, task_type, payload, max_attempts)
		SELECT t.id, $2, t.task_type, t.payload::jsonb, t.max_attempts
		FROM unnest($1::uuid[], $3::text[], $4::text[], $5::int4[])
		     AS t(id, task_type, payload, max_attempts)
	`

	selectJobByIdempotencyKeySQL = `
		SELECT id, request_hash, created_at
		FROM flowcore.jobs
		WHERE idempotency_key = $1
	`

	selectTaskCountsByJobSQL = `
		SELECT
			COUNT(*)::bigint AS total_tasks,
			COUNT(*) FILTER (WHERE status = 'queued')::bigint AS queued_tasks,
			COUNT(*) FILTER (WHERE status = 'running')::bigint AS running_tasks,
			COUNT(*) FILTER (WHERE status = 'retry_wait')::bigint AS retry_wait_tasks,
			COUNT(*) FILTER (WHERE status = 'succeeded')::bigint AS succeeded_tasks,
			COUNT(*) FILTER (WHERE status = 'failed')::bigint AS failed_tasks
		FROM flowcore.tasks
		WHERE job_id = $1
	`

	selectJobProgressSQL = `
		SELECT
			j.id,
			j.idempotency_key,
			j.created_at,
			COUNT(t.id)::bigint AS total_tasks,
			COUNT(*) FILTER (WHERE t.status = 'queued')::bigint AS queued_tasks,
			COUNT(*) FILTER (WHERE t.status = 'running')::bigint AS running_tasks,
			COUNT(*) FILTER (WHERE t.status = 'retry_wait')::bigint AS retry_wait_tasks,
			COUNT(*) FILTER (WHERE t.status = 'succeeded')::bigint AS succeeded_tasks,
			COUNT(*) FILTER (WHERE t.status = 'failed')::bigint AS failed_tasks
		FROM flowcore.jobs j
		LEFT JOIN flowcore.tasks t ON t.job_id = j.id
		WHERE j.id = $1
		GROUP BY j.id, j.idempotency_key, j.created_at
	`

	// Keyset-paginated task listing uses tasks_job_status_idx(job_id, status, id)
	// directly so UUIDv7 sequential inserts across many jobs never degenerate into
	// an O(total_table_rows) scan of tasks_pkey.
	listJobTasksFilteredNoCursorSQL = `
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM flowcore.tasks
		WHERE job_id = $1 AND status = $2
		ORDER BY id ASC
		LIMIT $3
	`

	listJobTasksFilteredCursorSQL = `
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM flowcore.tasks
		WHERE job_id = $1 AND status = $2 AND id > $3
		ORDER BY id ASC
		LIMIT $4
	`

	listJobTasksUnfilteredNoCursorSQL = `
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM (
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'running' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'retry_wait' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'succeeded' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'failed' ORDER BY id ASC LIMIT $2)
		) AS job_tasks
		ORDER BY id ASC
		LIMIT $2
	`

	listJobTasksUnfilteredCursorSQL = `
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM (
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'running' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'retry_wait' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'succeeded' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'failed' AND id > $2 ORDER BY id ASC LIMIT $3)
		) AS job_tasks
		ORDER BY id ASC
		LIMIT $3
	`

	jobExistsSQL = `SELECT EXISTS (SELECT 1 FROM flowcore.jobs WHERE id = $1)`
)

// CreateJob atomically persists a validated job and all of its tasks in a single
// READ COMMITTED transaction, or safely deduplicates / detects conflict on the
// idempotency key.
func (s *Store) CreateJob(ctx context.Context, sub domain.JobSubmission) (domain.AcceptedJob, error) {
	if s == nil || s.pool == nil || s.closed.Load() {
		return domain.AcceptedJob{}, NewError("create_job", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	if err := validateJobSubmission(sub); err != nil {
		return domain.AcceptedJob{}, err
	}

	qCtx, cancel := s.WithQueryTimeout(ctx)
	defer cancel()

	for attempt := 0; attempt < 2; attempt++ {
		tx, err := s.pool.BeginTx(qCtx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			if s.closed.Load() {
				return domain.AcceptedJob{}, NewError("create_job", ReasonShuttingDown, "", false, ErrShuttingDown)
			}
			return domain.AcceptedJob{}, ClassifyError("create_job", err)
		}

		accepted, err := s.createJobInTx(qCtx, tx, sub)
		if errors.Is(err, errRetryConcurrentIdempotency) {
			continue
		}
		if err != nil {
			if s.closed.Load() {
				return domain.AcceptedJob{}, NewError("create_job", ReasonShuttingDown, "", false, ErrShuttingDown)
			}
			return domain.AcceptedJob{}, err
		}
		return accepted, nil
	}

	return domain.AcceptedJob{}, NewError("create_job", ReasonDatabaseUnavailable, "", true, errRetryConcurrentIdempotency)
}

func (s *Store) createJobInTx(ctx context.Context, tx pgx.Tx, sub domain.JobSubmission) (domain.AcceptedJob, error) {
	defer rollbackTx(tx)

	var insertedIDPG pgtype.UUID
	var createdAt time.Time
	err := tx.QueryRow(ctx, insertJobSQL, uuidToPG(sub.ID), sub.IdempotencyKey, sub.RequestHash[:]).
		Scan(&insertedIDPG, &createdAt)
	if err == nil {
		taskIDs, taskTypes, payloads, maxAttempts := buildTaskBatchArrays(sub.Tasks)
		if _, execErr := tx.Exec(ctx, batchInsertTasksSQL, taskIDs, insertedIDPG, taskTypes, payloads, maxAttempts); execErr != nil {
			return domain.AcceptedJob{}, classifyCreateJobError(execErr)
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return domain.AcceptedJob{}, classifyCreateJobError(commitErr)
		}
		return domain.AcceptedJob{
			JobID:          pgToUUID(insertedIDPG),
			IdempotencyKey: sub.IdempotencyKey,
			Status:         domain.JobStatusQueued,
			TaskCount:      len(sub.Tasks),
			Deduplicated:   false,
			CreatedAt:      createdAt.UTC(),
		}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return domain.AcceptedJob{}, classifyCreateJobError(err)
	}

	// Under PostgreSQL READ COMMITTED, ON CONFLICT DO NOTHING waits for any
	// concurrent inserter to finish. ErrNoRows here means a committed row with
	// this idempotency_key already exists and is visible to the next statement.
	var existingIDPG pgtype.UUID
	var existingHash []byte
	var existingCreatedAt time.Time
	err = tx.QueryRow(ctx, selectJobByIdempotencyKeySQL, sub.IdempotencyKey).
		Scan(&existingIDPG, &existingHash, &existingCreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.AcceptedJob{}, errRetryConcurrentIdempotency
	}
	if err != nil {
		return domain.AcceptedJob{}, ClassifyError("create_job", err)
	}

	if !bytes.Equal(existingHash, sub.RequestHash[:]) {
		return domain.AcceptedJob{}, fmt.Errorf("postgres create_job: %w", ErrIdempotencyConflict)
	}

	var counts domain.TaskCounts
	err = tx.QueryRow(ctx, selectTaskCountsByJobSQL, existingIDPG).Scan(
		&counts.Total,
		&counts.Queued,
		&counts.Running,
		&counts.RetryWait,
		&counts.Succeeded,
		&counts.Failed,
	)
	if err != nil {
		return domain.AcceptedJob{}, ClassifyError("create_job", err)
	}

	// Read-only deduplication path: release the pooled transaction cleanly.
	_ = tx.Rollback(ctx)

	return domain.AcceptedJob{
		JobID:          pgToUUID(existingIDPG),
		IdempotencyKey: sub.IdempotencyKey,
		Status:         domain.DeriveJobStatus(counts),
		TaskCount:      int(counts.Total),
		Deduplicated:   true,
		CreatedAt:      existingCreatedAt.UTC(),
	}, nil
}

// GetJobProgress returns consistent aggregate task counts, derived status, and
// completion percentage for jobID in a single SQL query.
func (s *Store) GetJobProgress(ctx context.Context, jobID domain.UUID) (domain.JobProgress, error) {
	if s == nil || s.pool == nil || s.closed.Load() {
		return domain.JobProgress{}, NewError("get_job_progress", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	if jobID.IsZero() {
		return domain.JobProgress{}, &domain.ValidationError{
			Field:   "job_id",
			Code:    "invalid_job_id",
			Message: "job_id must not be zero",
		}
	}

	qCtx, cancel := s.WithQueryTimeout(ctx)
	defer cancel()

	var idPG pgtype.UUID
	var idempotencyKey string
	var createdAt time.Time
	var counts domain.TaskCounts

	err := s.pool.QueryRow(qCtx, selectJobProgressSQL, uuidToPG(jobID)).Scan(
		&idPG,
		&idempotencyKey,
		&createdAt,
		&counts.Total,
		&counts.Queued,
		&counts.Running,
		&counts.RetryWait,
		&counts.Succeeded,
		&counts.Failed,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.JobProgress{}, fmt.Errorf("postgres get_job_progress: %w", ErrJobNotFound)
	}
	if err != nil {
		if s.closed.Load() {
			return domain.JobProgress{}, NewError("get_job_progress", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return domain.JobProgress{}, ClassifyError("get_job_progress", err)
	}

	return domain.JobProgress{
		JobID:           pgToUUID(idPG),
		IdempotencyKey:  idempotencyKey,
		Status:          domain.DeriveJobStatus(counts),
		Counts:          counts,
		ProgressPercent: domain.ComputeProgressPercent(counts),
		CreatedAt:       createdAt.UTC(),
	}, nil
}

// ListJobTasks returns a deterministic keyset-paginated slice of task summaries
// ordered by task id ascending, excluding payloads and lease tokens.
func (s *Store) ListJobTasks(ctx context.Context, query domain.TaskListQuery) (domain.TasksPage, error) {
	if s == nil || s.pool == nil || s.closed.Load() {
		return domain.TasksPage{}, NewError("list_job_tasks", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	if err := validateTaskListQuery(query); err != nil {
		return domain.TasksPage{}, err
	}

	qCtx, cancel := s.WithQueryTimeout(ctx)
	defer cancel()

	jobIDPG := uuidToPG(query.JobID)
	fetchLimit := query.Limit + 1
	var (
		rows pgx.Rows
		err  error
	)
	switch {
	case query.Status != nil && query.Cursor != nil:
		rows, err = s.pool.Query(qCtx, listJobTasksFilteredCursorSQL, jobIDPG, string(*query.Status), uuidToPG(*query.Cursor), fetchLimit)
	case query.Status != nil:
		rows, err = s.pool.Query(qCtx, listJobTasksFilteredNoCursorSQL, jobIDPG, string(*query.Status), fetchLimit)
	case query.Cursor != nil:
		rows, err = s.pool.Query(qCtx, listJobTasksUnfilteredCursorSQL, jobIDPG, uuidToPG(*query.Cursor), fetchLimit)
	default:
		rows, err = s.pool.Query(qCtx, listJobTasksUnfilteredNoCursorSQL, jobIDPG, fetchLimit)
	}
	if err != nil {
		if s.closed.Load() {
			return domain.TasksPage{}, NewError("list_job_tasks", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return domain.TasksPage{}, ClassifyError("list_job_tasks", err)
	}
	defer rows.Close()

	items := make([]domain.TaskSummary, 0, min(query.Limit+1, 128))
	for rows.Next() {
		var (
			idPG       pgtype.UUID
			jobIDPG    pgtype.UUID
			taskType   string
			statusStr  string
			attempts   int32
			maxAtt     int32
			nextRunAt  pgtype.Timestamptz
			finishedAt pgtype.Timestamptz
			createdAt  time.Time
		)
		if err := rows.Scan(
			&idPG,
			&jobIDPG,
			&taskType,
			&statusStr,
			&attempts,
			&maxAtt,
			&nextRunAt,
			&finishedAt,
			&createdAt,
		); err != nil {
			if s.closed.Load() {
				return domain.TasksPage{}, NewError("list_job_tasks", ReasonShuttingDown, "", false, ErrShuttingDown)
			}
			return domain.TasksPage{}, ClassifyError("list_job_tasks", err)
		}

		item := domain.TaskSummary{
			ID:           pgToUUID(idPG),
			JobID:        pgToUUID(jobIDPG),
			TaskType:     taskType,
			Status:       domain.TaskState(statusStr),
			AttemptCount: attempts,
			MaxAttempts:  maxAtt,
			CreatedAt:    createdAt.UTC(),
		}
		if nextRunAt.Valid {
			t := nextRunAt.Time.UTC()
			item.NextRunAt = &t
		}
		if finishedAt.Valid {
			t := finishedAt.Time.UTC()
			item.FinishedAt = &t
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		if s.closed.Load() {
			return domain.TasksPage{}, NewError("list_job_tasks", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return domain.TasksPage{}, ClassifyError("list_job_tasks", err)
	}

	if len(items) == 0 {
		var exists bool
		if err := s.pool.QueryRow(qCtx, jobExistsSQL, uuidToPG(query.JobID)).Scan(&exists); err != nil {
			if s.closed.Load() {
				return domain.TasksPage{}, NewError("list_job_tasks", ReasonShuttingDown, "", false, ErrShuttingDown)
			}
			return domain.TasksPage{}, ClassifyError("list_job_tasks", err)
		}
		if !exists {
			return domain.TasksPage{}, fmt.Errorf("postgres list_job_tasks: %w", ErrJobNotFound)
		}
	}

	return buildTasksPage(query.JobID, items, query.Limit), nil
}

func validateJobSubmission(sub domain.JobSubmission) error {
	if sub.ID.IsZero() {
		return &domain.ValidationError{
			Field:   "id",
			Code:    "invalid_job_id",
			Message: "job id must not be zero",
		}
	}
	if strings.TrimSpace(sub.IdempotencyKey) == "" {
		return &domain.ValidationError{
			Field:   "idempotency_key",
			Code:    "missing_idempotency_key",
			Message: "idempotency_key is required",
		}
	}
	if len(sub.IdempotencyKey) > config.MaxAllowedIdempotencyKeyBytes {
		return &domain.ValidationError{
			Field:   "idempotency_key",
			Code:    "idempotency_key_too_long",
			Message: fmt.Sprintf("idempotency_key length (%d bytes) exceeds maximum of %d bytes", len(sub.IdempotencyKey), config.MaxAllowedIdempotencyKeyBytes),
		}
	}
	if len(sub.Tasks) == 0 {
		return &domain.ValidationError{
			Field:   "tasks",
			Code:    "empty_tasks",
			Message: "at least one task is required",
		}
	}
	for i, task := range sub.Tasks {
		if task.ID.IsZero() {
			return &domain.ValidationError{
				Field:   fmt.Sprintf("tasks[%d].id", i),
				Code:    "invalid_task_id",
				Message: "task id must not be zero",
			}
		}
		if strings.TrimSpace(task.Type) == "" || len(task.Type) > config.MaxAllowedTaskTypeBytes {
			return &domain.ValidationError{
				Field:   fmt.Sprintf("tasks[%d].type", i),
				Code:    "invalid_task_type",
				Message: fmt.Sprintf("task type must be between 1 and %d bytes", config.MaxAllowedTaskTypeBytes),
			}
		}
		if task.MaxAttempts < domain.MinTaskMaxAttempts || task.MaxAttempts > domain.MaxTaskMaxAttempts {
			return &domain.ValidationError{
				Field:   fmt.Sprintf("tasks[%d].max_attempts", i),
				Code:    "invalid_max_attempts",
				Message: fmt.Sprintf("max_attempts must be between %d and %d", domain.MinTaskMaxAttempts, domain.MaxTaskMaxAttempts),
			}
		}
		if len(task.CanonicalPayload) == 0 {
			return &domain.ValidationError{
				Field:   fmt.Sprintf("tasks[%d].payload", i),
				Code:    "invalid_payload",
				Message: "task payload must not be empty",
			}
		}
	}
	return nil
}

func validateTaskListQuery(query domain.TaskListQuery) error {
	if query.JobID.IsZero() {
		return &domain.ValidationError{
			Field:   "job_id",
			Code:    "invalid_job_id",
			Message: "job_id must not be zero",
		}
	}
	if query.Status != nil && !domain.IsValidTaskState(string(*query.Status)) {
		return &domain.ValidationError{
			Field:   "status",
			Code:    "invalid_status",
			Message: "status must be one of queued, running, retry_wait, succeeded, failed",
		}
	}
	if query.Limit <= 0 || query.Limit > config.MaxAllowedPageLimit {
		return &domain.ValidationError{
			Field:   "limit",
			Code:    "invalid_limit",
			Message: fmt.Sprintf("limit must be between 1 and %d", config.MaxAllowedPageLimit),
		}
	}
	return nil
}

func buildTaskBatchArrays(tasks []domain.TaskSpec) (ids []pgtype.UUID, types []string, payloads []string, maxAttempts []int32) {
	ids = make([]pgtype.UUID, len(tasks))
	types = make([]string, len(tasks))
	payloads = make([]string, len(tasks))
	maxAttempts = make([]int32, len(tasks))

	for i, task := range tasks {
		ids[i] = uuidToPG(task.ID)
		types[i] = task.Type
		payloads[i] = string(task.CanonicalPayload)
		maxAttempts[i] = task.MaxAttempts
	}
	return ids, types, payloads, maxAttempts
}

func buildTasksPage(jobID domain.UUID, items []domain.TaskSummary, limit int) domain.TasksPage {
	if len(items) == 0 {
		return domain.TasksPage{
			JobID:   jobID,
			Tasks:   []domain.TaskSummary{},
			HasMore: false,
		}
	}

	hasMore := false
	var nextCursor *domain.UUID
	pageItems := items
	if len(items) > limit {
		hasMore = true
		pageItems = items[:limit:limit]
		lastID := pageItems[len(pageItems)-1].ID
		nextCursor = &lastID
	}

	return domain.TasksPage{
		JobID:      jobID,
		Tasks:      pageItems,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}
}

func classifyCreateJobError(err error) error {
	if err == nil {
		return nil
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && (pgErr.Code == "23514" || pgErr.Code == "22P02") {
		return &domain.ValidationError{
			Field:   "submission",
			Code:    "constraint_violation",
			Message: "job submission violates storage constraints",
		}
	}
	return ClassifyError("create_job", err)
}

func rollbackTx(tx pgx.Tx) {
	rbCtx, cancel := context.WithTimeout(context.Background(), txRollbackTimeout)
	defer cancel()
	_ = tx.Rollback(rbCtx)
}

func uuidToPG(id domain.UUID) pgtype.UUID {
	return pgtype.UUID{Bytes: [16]byte(id), Valid: true}
}

func pgToUUID(id pgtype.UUID) domain.UUID {
	return domain.UUID(id.Bytes)
}
