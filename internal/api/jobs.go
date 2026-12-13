package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
)

const (
	opSubmitJob    = "submit_job"
	opGetJob       = "get_job"
	opListJobTasks = "list_job_tasks"
)

// JobStore defines the persistence operations required by the job HTTP API.
type JobStore interface {
	CreateJob(ctx context.Context, sub domain.JobSubmission) (domain.AcceptedJob, error)
	GetJobProgress(ctx context.Context, jobID domain.UUID) (domain.JobProgress, error)
	ListJobTasks(ctx context.Context, query domain.TaskListQuery) (domain.TasksPage, error)
}

// ServerDependencies configures the complete FlowCore HTTP server handler.
type ServerDependencies struct {
	Readiness ReadinessChecker
	Jobs      JobStore
	Limits    config.LimitsConfig
	Logger    *slog.Logger

	// Workers and Execution enable the Phase 04 worker endpoints. They are
	// registered only when Workers is set and Execution has a worker token.
	Workers   WorkerStore
	Execution config.ExecutionConfig
	// Rand drives retry jitter; nil uses math/rand/v2.
	Rand domain.RandSource
}

type jobProgressResponse struct {
	JobID           domain.UUID      `json:"job_id"`
	IdempotencyKey  string           `json:"idempotency_key"`
	Status          domain.JobStatus `json:"status"`
	TotalTasks      int64            `json:"total_tasks"`
	QueuedTasks     int64            `json:"queued_tasks"`
	RunningTasks    int64            `json:"running_tasks"`
	RetryWaitTasks  int64            `json:"retry_wait_tasks"`
	SucceededTasks  int64            `json:"succeeded_tasks"`
	FailedTasks     int64            `json:"failed_tasks"`
	ProgressPercent float64          `json:"progress_percent"`
	CreatedAt       time.Time        `json:"created_at"`
}

type tasksPageResponse struct {
	JobID      domain.UUID          `json:"job_id"`
	Tasks      []domain.TaskSummary `json:"tasks"`
	NextCursor *domain.UUID         `json:"next_cursor,omitempty"`
	HasMore    bool                 `json:"has_more"`
}

var fallbackRequestSeq atomic.Uint64

// NewServerHandler builds the HTTP router exposing Phase 02 health endpoints
// alongside the Phase 03 /v1/jobs API endpoints.
func NewServerHandler(deps ServerDependencies) http.Handler {
	limits := deps.Limits
	if limits == (config.LimitsConfig{}) {
		limits = config.DefaultLimitsConfig()
	}

	mux := http.NewServeMux()
	healthHandler := NewHandler(deps.Readiness, deps.Logger)
	mux.Handle("/health/live", healthHandler)
	mux.Handle("/health/ready", healthHandler)

	s := &jobServer{
		jobs:   deps.Jobs,
		limits: limits,
		logger: deps.Logger,
	}

	mux.HandleFunc("POST /v1/jobs", s.handleSubmitJob)
	mux.HandleFunc("GET /v1/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("GET /v1/jobs/{id}/tasks", s.handleListJobTasks)
	registerWorkerRoutes(mux, deps, limits)

	return mux
}

type jobServer struct {
	jobs   JobStore
	limits config.LimitsConfig
	logger *slog.Logger
}

func (s *jobServer) handleSubmitJob(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID := resolveRequestID(r)

	if !hasJSONContentType(r.Header.Get("Content-Type")) {
		ce := classifiedError{
			statusCode: http.StatusUnsupportedMediaType,
			code:       "unsupported_media_type",
			message:    "Content-Type must be application/json",
		}
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opSubmitJob, start, ce.statusCode, "rejected", "", nil, ce.code)
		return
	}

	raw, decodeErr := decodeJobSubmissionBody(w, r, s.limits.MaxRequestBodyBytes)
	if decodeErr != nil {
		writeError(w, reqID, *decodeErr)
		s.logRequest(r.Context(), reqID, opSubmitJob, start, decodeErr.statusCode, "rejected", "", nil, decodeErr.code)
		return
	}

	raw.HeaderKey = r.Header.Get("Idempotency-Key")
	sub, err := domain.NormalizeAndValidateSubmission(raw, s.limits)
	if err != nil {
		if ce, ok := classifyValidationError(err, "validation_error", "job submission validation failed"); ok {
			writeError(w, reqID, ce)
			s.logRequest(r.Context(), reqID, opSubmitJob, start, ce.statusCode, "rejected", "", nil, ce.code)
			return
		}
		ce := classifyStoreError(err)
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opSubmitJob, start, ce.statusCode, "error", "", nil, ce.code)
		return
	}

	if s.jobs == nil {
		ce := serviceUnavailableError()
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opSubmitJob, start, ce.statusCode, "unavailable", "", nil, ce.code)
		return
	}

	accepted, err := s.jobs.CreateJob(r.Context(), sub)
	if err != nil {
		ce := classifyStoreError(err)
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opSubmitJob, start, ce.statusCode, outcomeForStatus(ce.statusCode), "", nil, ce.code)
		return
	}

	if !accepted.CreatedAt.IsZero() {
		accepted.CreatedAt = accepted.CreatedAt.UTC()
	}

	statusCode := http.StatusCreated
	outcome := "created"
	if accepted.Deduplicated {
		statusCode = http.StatusOK
		outcome = "deduplicated"
	} else {
		w.Header().Set("Location", "/v1/jobs/"+accepted.JobID.String())
	}

	taskCount := accepted.TaskCount
	writeJSON(w, statusCode, reqID, accepted)
	s.logRequest(r.Context(), reqID, opSubmitJob, start, statusCode, outcome, accepted.JobID.String(), &taskCount, "")
}

func (s *jobServer) handleGetJob(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID := resolveRequestID(r)

	jobID, err := domain.ParseUUID(r.PathValue("id"))
	if err != nil {
		ce := classifiedError{
			statusCode: http.StatusBadRequest,
			code:       "invalid_job_id",
			message:    "job_id must be a valid canonical UUID",
			details: []ErrorDetail{
				{
					Field:   "job_id",
					Code:    "invalid_job_id",
					Message: "job_id must be a valid canonical UUID",
				},
			},
		}
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opGetJob, start, ce.statusCode, "rejected", "", nil, ce.code)
		return
	}

	if s.jobs == nil {
		ce := serviceUnavailableError()
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opGetJob, start, ce.statusCode, "unavailable", jobID.String(), nil, ce.code)
		return
	}

	progress, err := s.jobs.GetJobProgress(r.Context(), jobID)
	if err != nil {
		ce := classifyStoreError(err)
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opGetJob, start, ce.statusCode, outcomeForStatus(ce.statusCode), jobID.String(), nil, ce.code)
		return
	}

	createdAt := progress.CreatedAt
	if !createdAt.IsZero() {
		createdAt = createdAt.UTC()
	}

	resp := jobProgressResponse{
		JobID:           progress.JobID,
		IdempotencyKey:  progress.IdempotencyKey,
		Status:          progress.Status,
		TotalTasks:      progress.Counts.Total,
		QueuedTasks:     progress.Counts.Queued,
		RunningTasks:    progress.Counts.Running,
		RetryWaitTasks:  progress.Counts.RetryWait,
		SucceededTasks:  progress.Counts.Succeeded,
		FailedTasks:     progress.Counts.Failed,
		ProgressPercent: progress.ProgressPercent,
		CreatedAt:       createdAt,
	}

	taskCount := int(progress.Counts.Total)
	writeJSON(w, http.StatusOK, reqID, resp)
	s.logRequest(r.Context(), reqID, opGetJob, start, http.StatusOK, "ok", progress.JobID.String(), &taskCount, "")
}

func (s *jobServer) handleListJobTasks(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	reqID := resolveRequestID(r)

	q := r.URL.Query()
	query, err := domain.ValidateTaskListQuery(
		r.PathValue("id"),
		q.Get("status"),
		q.Get("cursor"),
		q.Get("limit"),
		s.limits,
	)
	if err != nil {
		if ce, ok := classifyValidationError(err, "invalid_query", "invalid task list query parameters"); ok {
			writeError(w, reqID, ce)
			s.logRequest(r.Context(), reqID, opListJobTasks, start, ce.statusCode, "rejected", "", nil, ce.code)
			return
		}
		ce := classifyStoreError(err)
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opListJobTasks, start, ce.statusCode, "error", "", nil, ce.code)
		return
	}

	if s.jobs == nil {
		ce := serviceUnavailableError()
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opListJobTasks, start, ce.statusCode, "unavailable", query.JobID.String(), nil, ce.code)
		return
	}

	page, err := s.jobs.ListJobTasks(r.Context(), query)
	if err != nil {
		ce := classifyStoreError(err)
		writeError(w, reqID, ce)
		s.logRequest(r.Context(), reqID, opListJobTasks, start, ce.statusCode, outcomeForStatus(ce.statusCode), query.JobID.String(), nil, ce.code)
		return
	}

	tasks := page.Tasks
	if tasks == nil {
		tasks = []domain.TaskSummary{}
	}

	resp := tasksPageResponse{
		JobID:      page.JobID,
		Tasks:      tasks,
		NextCursor: page.NextCursor,
		HasMore:    page.HasMore,
	}

	taskCount := len(tasks)
	writeJSON(w, http.StatusOK, reqID, resp)
	s.logRequest(r.Context(), reqID, opListJobTasks, start, http.StatusOK, "ok", page.JobID.String(), &taskCount, "")
}

func hasJSONContentType(raw string) bool {
	if raw == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(raw)
	if err != nil {
		return false
	}
	return strings.EqualFold(mediaType, "application/json")
}

func decodeJobSubmissionBody(w http.ResponseWriter, r *http.Request, maxBodyBytes int64) (domain.RawJobSubmission, *classifiedError) {
	if r.Body == nil {
		ce := invalidJSONError("request body must not be empty")
		return domain.RawJobSubmission{}, &ce
	}

	limited := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	body, err := io.ReadAll(limited)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			ce := classifiedError{
				statusCode: http.StatusRequestEntityTooLarge,
				code:       "request_too_large",
				message:    fmt.Sprintf("request body exceeds maximum allowed size of %d bytes", maxBodyBytes),
			}
			return domain.RawJobSubmission{}, &ce
		}
		ce := invalidJSONError("unable to read request body")
		return domain.RawJobSubmission{}, &ce
	}

	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		ce := invalidJSONError("request body must not be empty")
		return domain.RawJobSubmission{}, &ce
	}
	if trimmed[0] != '{' {
		ce := invalidJSONError("request body must be a JSON object")
		return domain.RawJobSubmission{}, &ce
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()

	var raw domain.RawJobSubmission
	if err := dec.Decode(&raw); err != nil {
		if strings.HasPrefix(err.Error(), "json: unknown field ") {
			ce := invalidJSONError("request body contains an unknown field")
			return domain.RawJobSubmission{}, &ce
		}
		ce := invalidJSONError("request body must be valid JSON")
		return domain.RawJobSubmission{}, &ce
	}

	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		ce := invalidJSONError("request body must contain a single JSON object")
		return domain.RawJobSubmission{}, &ce
	}

	return raw, nil
}

func resolveRequestID(r *http.Request) string {
	if candidate := r.Header.Get("X-Request-Id"); isValidRequestID(candidate) {
		return candidate
	}
	id, err := domain.NewUUIDv4()
	if err == nil {
		return id.String()
	}
	seq := fallbackRequestSeq.Add(1)
	return fmt.Sprintf("req-%d-%d", time.Now().UnixNano(), seq)
}

func isValidRequestID(s string) bool {
	if len(s) < 1 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func outcomeForStatus(statusCode int) string {
	switch statusCode {
	case http.StatusNotFound:
		return "not_found"
	case http.StatusConflict:
		return "conflict"
	case http.StatusServiceUnavailable:
		return "unavailable"
	default:
		if statusCode >= 400 && statusCode < 500 {
			return "rejected"
		}
		if statusCode >= 500 {
			return "error"
		}
		return "ok"
	}
}

func (s *jobServer) logRequest(
	ctx context.Context,
	reqID string,
	operation string,
	start time.Time,
	statusCode int,
	outcome string,
	jobID string,
	taskCount *int,
	errorCategory string,
) {
	if s.logger == nil {
		return
	}

	durationMs := time.Since(start).Milliseconds()
	attrs := []slog.Attr{
		slog.String("request_id", reqID),
		slog.String("operation", operation),
		slog.Int64("duration_ms", durationMs),
		slog.String("outcome", outcome),
		slog.Int("status_code", statusCode),
	}
	if jobID != "" {
		attrs = append(attrs, slog.String("job_id", jobID))
	}
	if taskCount != nil {
		attrs = append(attrs, slog.Int("task_count", *taskCount))
	}
	if errorCategory != "" {
		attrs = append(attrs, slog.String("error_category", errorCategory))
	}

	level := slog.LevelInfo
	if statusCode >= 500 && statusCode != http.StatusServiceUnavailable {
		level = slog.LevelError
	} else if statusCode >= 400 {
		level = slog.LevelWarn
	}

	s.logger.LogAttrs(ctx, level, "http job api request", attrs...)
}
