package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/jackc/pgx/v5/pgconn"
)

func newUnreachableStoreForUnitTest(t *testing.T) *Store {
	t.Helper()
	addr := closedLocalAddress(t)
	cfg := config.DefaultDatabaseConfig(fmt.Sprintf("postgres://u:p@%s/flowcore_test?sslmode=disable", addr))
	cfg.MinConns = 0
	cfg.ConnectTimeout = 200 * time.Millisecond
	cfg.QueryTimeout = 300 * time.Millisecond
	cfg.HealthTimeout = 100 * time.Millisecond

	st, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(st.Close)
	return st
}

func makeValidSubmission(t *testing.T) domain.JobSubmission {
	t.Helper()
	raw := domain.RawJobSubmission{
		IdempotencyKey: "job-key-001",
		Tasks: []domain.RawTaskInput{
			{
				Type:    "email.send",
				Payload: []byte(`{"b":2,"a":1}`),
			},
			{
				Type:    "webhook.post",
				Payload: []byte(`{"ok":true}`),
			},
		},
	}
	sub, err := domain.NormalizeAndValidateSubmission(raw, config.DefaultLimitsConfig())
	if err != nil {
		t.Fatalf("NormalizeAndValidateSubmission: %v", err)
	}
	return sub
}

func TestAppSentinelsDoNotMapToReadinessReasons(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		sentinel error
	}{
		{
			name:     "idempotency_conflict_direct",
			err:      ErrIdempotencyConflict,
			sentinel: ErrIdempotencyConflict,
		},
		{
			name:     "idempotency_conflict_wrapped",
			err:      fmt.Errorf("postgres create_job: %w", ErrIdempotencyConflict),
			sentinel: ErrIdempotencyConflict,
		},
		{
			name:     "job_not_found_direct",
			err:      ErrJobNotFound,
			sentinel: ErrJobNotFound,
		},
		{
			name:     "job_not_found_wrapped",
			err:      fmt.Errorf("postgres get_job_progress: %w", ErrJobNotFound),
			sentinel: ErrJobNotFound,
		},
		{
			name:     "domain_validation_sentinel",
			err:      domain.ErrValidation,
			sentinel: domain.ErrValidation,
		},
		{
			name:     "domain_validation_struct",
			err:      &domain.ValidationError{Field: "tasks", Code: "empty_tasks", Message: "at least one task is required"},
			sentinel: domain.ErrValidation,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !errors.Is(tc.err, tc.sentinel) {
				t.Fatalf("expected errors.Is(%v, %v) == true", tc.err, tc.sentinel)
			}
			if got := ReasonOf(tc.err); got != "" {
				t.Fatalf("ReasonOf(%v) = %q, want empty string", tc.err, got)
			}
			if IsRetryable(tc.err) {
				t.Fatalf("IsRetryable(%v) = true, want false", tc.err)
			}
			if got := SQLState(tc.err); got != "" {
				t.Fatalf("SQLState(%v) = %q, want empty string", tc.err, got)
			}

			classified := ClassifyError("test_op", tc.err)
			if !errors.Is(classified, tc.sentinel) {
				t.Fatalf("ClassifyError lost sentinel %v: got %v", tc.sentinel, classified)
			}
			if got := ReasonOf(classified); got != "" {
				t.Fatalf("ReasonOf(classified) = %q, want empty string", got)
			}
			if IsRetryable(classified) {
				t.Fatalf("IsRetryable(classified) = true, want false")
			}
		})
	}
}

func TestClassifyCreateJobError(t *testing.T) {
	if classifyCreateJobError(nil) != nil {
		t.Fatal("classifyCreateJobError(nil) should return nil")
	}

	for _, code := range []string{"23514", "22P02"} {
		pgErr := &pgconn.PgError{
			Code:    code,
			Message: `invalid input syntax for type json: {"secret_payload":"sensitive"}`,
		}
		err := classifyCreateJobError(pgErr)
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("SQLSTATE %s: expected errors.Is(err, domain.ErrValidation), got %v", code, err)
		}
		if ReasonOf(err) != "" {
			t.Fatalf("SQLSTATE %s: ReasonOf = %q, want empty", code, ReasonOf(err))
		}
		if IsRetryable(err) {
			t.Fatalf("SQLSTATE %s: IsRetryable = true, want false", code)
		}
		if strings.Contains(err.Error(), "sensitive") {
			t.Fatalf("SQLSTATE %s: error leaked payload: %v", code, err)
		}
	}

	timeoutErr := classifyCreateJobError(&pgconn.PgError{Code: "57014", Message: "query canceled"})
	if !errors.Is(timeoutErr, ErrDatabaseTimeout) || ReasonOf(timeoutErr) != ReasonDatabaseTimeout {
		t.Fatalf("57014 got (%v, reason=%q), want database_timeout", timeoutErr, ReasonOf(timeoutErr))
	}

	retryableErr := classifyCreateJobError(&pgconn.PgError{Code: "40001", Message: "serialization failure"})
	if !IsRetryable(retryableErr) || ReasonOf(retryableErr) != "" {
		t.Fatalf("40001 got (retryable=%v, reason=%q), want (true, empty)", IsRetryable(retryableErr), ReasonOf(retryableErr))
	}
}

func TestStoreGuardsNilAndClosed(t *testing.T) {
	validSub := makeValidSubmission(t)
	validID := validSub.ID
	validQuery := domain.TaskListQuery{JobID: validID, Limit: 10}

	closedStore := newUnreachableStoreForUnitTest(t)
	closedStore.Close()

	stores := []struct {
		name string
		s    *Store
	}{
		{name: "nil_store", s: nil},
		{name: "nil_pool", s: &Store{}},
		{name: "closed_store", s: closedStore},
	}

	for _, sc := range stores {
		t.Run(sc.name, func(t *testing.T) {
			_, err := sc.s.CreateJob(context.Background(), validSub)
			if !errors.Is(err, ErrShuttingDown) || ReasonOf(err) != ReasonShuttingDown {
				t.Fatalf("CreateJob = (%v, reason=%q), want shutting_down", err, ReasonOf(err))
			}

			_, err = sc.s.GetJobProgress(context.Background(), validID)
			if !errors.Is(err, ErrShuttingDown) || ReasonOf(err) != ReasonShuttingDown {
				t.Fatalf("GetJobProgress = (%v, reason=%q), want shutting_down", err, ReasonOf(err))
			}

			_, err = sc.s.ListJobTasks(context.Background(), validQuery)
			if !errors.Is(err, ErrShuttingDown) || ReasonOf(err) != ReasonShuttingDown {
				t.Fatalf("ListJobTasks = (%v, reason=%q), want shutting_down", err, ReasonOf(err))
			}
		})
	}
}

func TestInFlightQueriesAllowedDuringMarkShuttingDownBeforeClose(t *testing.T) {
	st := newUnreachableStoreForUnitTest(t)
	st.MarkShuttingDown()

	sub := makeValidSubmission(t)

	// MarkShuttingDown gates readiness checks, but in-flight HTTP drain queries
	// must continue using the pool until Close() is called. Because the local
	// port is closed, these must fail with ErrDatabaseUnavailable rather than ErrShuttingDown.
	if _, err := st.CreateJob(context.Background(), sub); errors.Is(err, ErrShuttingDown) {
		t.Fatalf("CreateJob rejected during MarkShuttingDown before Close: %v", err)
	}
	if _, err := st.GetJobProgress(context.Background(), sub.ID); errors.Is(err, ErrShuttingDown) {
		t.Fatalf("GetJobProgress rejected during MarkShuttingDown before Close: %v", err)
	}
	if _, err := st.ListJobTasks(context.Background(), domain.TaskListQuery{JobID: sub.ID, Limit: 10}); errors.Is(err, ErrShuttingDown) {
		t.Fatalf("ListJobTasks rejected during MarkShuttingDown before Close: %v", err)
	}
}

func TestCreateJobSubmissionValidationGuards(t *testing.T) {
	st := newUnreachableStoreForUnitTest(t)
	base := makeValidSubmission(t)

	invalidCases := []struct {
		name   string
		mutate func(domain.JobSubmission) domain.JobSubmission
	}{
		{
			name: "zero_job_id",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				s.ID = domain.Zero
				return s
			},
		},
		{
			name: "empty_idempotency_key",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				s.IdempotencyKey = ""
				return s
			},
		},
		{
			name: "whitespace_idempotency_key",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				s.IdempotencyKey = "   \t  "
				return s
			},
		},
		{
			name: "oversized_idempotency_key",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				s.IdempotencyKey = strings.Repeat("k", config.MaxAllowedIdempotencyKeyBytes+1)
				return s
			},
		},
		{
			name: "nil_tasks",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				s.Tasks = nil
				return s
			},
		},
		{
			name: "empty_tasks",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				s.Tasks = []domain.TaskSpec{}
				return s
			},
		},
		{
			name: "zero_task_id",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				tasks := append([]domain.TaskSpec(nil), s.Tasks...)
				tasks[0].ID = domain.Zero
				s.Tasks = tasks
				return s
			},
		},
		{
			name: "empty_task_type",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				tasks := append([]domain.TaskSpec(nil), s.Tasks...)
				tasks[0].Type = "  "
				s.Tasks = tasks
				return s
			},
		},
		{
			name: "oversized_task_type",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				tasks := append([]domain.TaskSpec(nil), s.Tasks...)
				tasks[0].Type = strings.Repeat("t", config.MaxAllowedTaskTypeBytes+1)
				s.Tasks = tasks
				return s
			},
		},
		{
			name: "max_attempts_too_low",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				tasks := append([]domain.TaskSpec(nil), s.Tasks...)
				tasks[0].MaxAttempts = 0
				s.Tasks = tasks
				return s
			},
		},
		{
			name: "max_attempts_too_high",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				tasks := append([]domain.TaskSpec(nil), s.Tasks...)
				tasks[0].MaxAttempts = domain.MaxTaskMaxAttempts + 1
				s.Tasks = tasks
				return s
			},
		},
		{
			name: "empty_canonical_payload",
			mutate: func(s domain.JobSubmission) domain.JobSubmission {
				tasks := append([]domain.TaskSpec(nil), s.Tasks...)
				tasks[0].CanonicalPayload = nil
				s.Tasks = tasks
				return s
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			sub := tc.mutate(base)
			_, err := st.CreateJob(context.Background(), sub)
			if !errors.Is(err, domain.ErrValidation) {
				t.Fatalf("CreateJob(%s) = %v, want domain.ErrValidation", tc.name, err)
			}
			if ReasonOf(err) != "" {
				t.Fatalf("ReasonOf(%v) = %q, want empty", err, ReasonOf(err))
			}
		})
	}
}

func TestReadValidationGuards(t *testing.T) {
	st := newUnreachableStoreForUnitTest(t)

	if _, err := st.GetJobProgress(context.Background(), domain.Zero); !errors.Is(err, domain.ErrValidation) {
		t.Fatalf("GetJobProgress(Zero) = %v, want domain.ErrValidation", err)
	}

	validID, err := domain.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	badStatus := domain.TaskState("bogus")

	invalidQueries := []struct {
		name string
		q    domain.TaskListQuery
	}{
		{
			name: "zero_job_id",
			q:    domain.TaskListQuery{JobID: domain.Zero, Limit: 10},
		},
		{
			name: "invalid_status",
			q:    domain.TaskListQuery{JobID: validID, Status: &badStatus, Limit: 10},
		},
		{
			name: "limit_zero",
			q:    domain.TaskListQuery{JobID: validID, Limit: 0},
		},
		{
			name: "limit_negative",
			q:    domain.TaskListQuery{JobID: validID, Limit: -5},
		},
		{
			name: "limit_exceeds_max",
			q:    domain.TaskListQuery{JobID: validID, Limit: config.MaxAllowedPageLimit + 1},
		},
	}

	for _, tc := range invalidQueries {
		t.Run(tc.name, func(t *testing.T) {
			_, err := st.ListJobTasks(context.Background(), tc.q)
			if !errors.Is(err, domain.ErrValidation) {
				t.Fatalf("ListJobTasks(%s) = %v, want domain.ErrValidation", tc.name, err)
			}
			if ReasonOf(err) != "" {
				t.Fatalf("ReasonOf(%v) = %q, want empty", err, ReasonOf(err))
			}
		})
	}
}

func TestBuildTaskBatchArrays(t *testing.T) {
	sub := makeValidSubmission(t)
	ids, types, payloads, maxAttempts := buildTaskBatchArrays(sub.Tasks)

	if len(ids) != len(sub.Tasks) || len(types) != len(sub.Tasks) || len(payloads) != len(sub.Tasks) || len(maxAttempts) != len(sub.Tasks) {
		t.Fatalf("unexpected slice lengths: ids=%d types=%d payloads=%d maxAttempts=%d", len(ids), len(types), len(payloads), len(maxAttempts))
	}

	for i, task := range sub.Tasks {
		if !ids[i].Valid {
			t.Fatalf("ids[%d].Valid = false, want true", i)
		}
		if got := pgToUUID(ids[i]); got != task.ID {
			t.Fatalf("ids[%d] = %s, want %s", i, got, task.ID)
		}
		if types[i] != task.Type {
			t.Fatalf("types[%d] = %q, want %q", i, types[i], task.Type)
		}
		if payloads[i] != string(task.CanonicalPayload) {
			t.Fatalf("payloads[%d] = %q, want %q", i, payloads[i], string(task.CanonicalPayload))
		}
		if maxAttempts[i] != task.MaxAttempts {
			t.Fatalf("maxAttempts[%d] = %d, want %d", i, maxAttempts[i], task.MaxAttempts)
		}
	}
}

func TestBuildTasksPageCursorSlicing(t *testing.T) {
	jobID, err := domain.NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7: %v", err)
	}
	taskIDs, err := domain.NewBatchUUIDv7(4)
	if err != nil {
		t.Fatalf("NewBatchUUIDv7: %v", err)
	}

	makeSummaries := func(count int) []domain.TaskSummary {
		out := make([]domain.TaskSummary, count)
		for i := 0; i < count; i++ {
			out[i] = domain.TaskSummary{
				ID:       taskIDs[i],
				JobID:    jobID,
				TaskType: fmt.Sprintf("type-%d", i),
				Status:   domain.TaskStateQueued,
			}
		}
		return out
	}

	t.Run("empty_nil", func(t *testing.T) {
		page := buildTasksPage(jobID, nil, 10)
		if page.JobID != jobID {
			t.Fatalf("JobID = %s, want %s", page.JobID, jobID)
		}
		if page.Tasks == nil || len(page.Tasks) != 0 {
			t.Fatalf("expected non-nil empty Tasks slice, got %#v", page.Tasks)
		}
		if page.HasMore || page.NextCursor != nil {
			t.Fatalf("expected HasMore=false and NextCursor=nil, got (%v, %v)", page.HasMore, page.NextCursor)
		}
	})

	t.Run("under_limit", func(t *testing.T) {
		items := makeSummaries(2)
		page := buildTasksPage(jobID, items, 5)
		if len(page.Tasks) != 2 || page.HasMore || page.NextCursor != nil {
			t.Fatalf("unexpected page: len=%d hasMore=%v cursor=%v", len(page.Tasks), page.HasMore, page.NextCursor)
		}
	})

	t.Run("exact_limit", func(t *testing.T) {
		items := makeSummaries(3)
		page := buildTasksPage(jobID, items, 3)
		if len(page.Tasks) != 3 || page.HasMore || page.NextCursor != nil {
			t.Fatalf("unexpected page: len=%d hasMore=%v cursor=%v", len(page.Tasks), page.HasMore, page.NextCursor)
		}
	})

	t.Run("limit_plus_one_sets_cursor", func(t *testing.T) {
		items := makeSummaries(4)
		page := buildTasksPage(jobID, items, 3)
		if !page.HasMore {
			t.Fatal("expected HasMore == true")
		}
		if len(page.Tasks) != 3 || cap(page.Tasks) != 3 {
			t.Fatalf("len=%d cap=%d, want (3, 3)", len(page.Tasks), cap(page.Tasks))
		}
		if page.NextCursor == nil || *page.NextCursor != taskIDs[2] {
			t.Fatalf("NextCursor = %v, want %s", page.NextCursor, taskIDs[2])
		}
	})

	t.Run("limit_one_with_two_rows", func(t *testing.T) {
		items := makeSummaries(2)
		page := buildTasksPage(jobID, items, 1)
		if !page.HasMore || len(page.Tasks) != 1 {
			t.Fatalf("unexpected page: len=%d hasMore=%v", len(page.Tasks), page.HasMore)
		}
		if page.NextCursor == nil || *page.NextCursor != taskIDs[0] {
			t.Fatalf("NextCursor = %v, want %s", page.NextCursor, taskIDs[0])
		}
	})
}
