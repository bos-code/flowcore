package api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

const (
	opClaimTasks    = "claim_tasks"
	opHeartbeat     = "heartbeat"
	opCompleteTask  = "complete_task"
	opFailTask      = "fail_task"
	opListAttempts  = "list_task_attempts"
	opWorkerAuth    = "worker_auth"
	maxWorkerBody   = 128 << 10
	bearerPrefix    = "Bearer "
	workerAuthRealm = `Bearer realm="flowcore-worker"`
)

// WorkerStore defines the persistence operations required by the worker API.
type WorkerStore interface {
	ClaimTasks(ctx context.Context, p postgres.ClaimParams) ([]domain.ClaimedTask, error)
	Heartbeat(ctx context.Context, taskID, token domain.UUID, lease time.Duration) (time.Time, error)
	Complete(ctx context.Context, p postgres.CompleteParams) (domain.AckOutcome, error)
	FailTask(ctx context.Context, p postgres.FailParams) (domain.AckOutcome, error)
	ListTaskAttempts(ctx context.Context, taskID domain.UUID) ([]domain.TaskAttempt, error)
}

type globalRand struct{}

func (globalRand) Int64N(n int64) int64 { return rand.Int64N(n) }

type workerServer struct {
	store     WorkerStore
	exec      config.ExecutionConfig
	limits    config.LimitsConfig
	logger    *slog.Logger
	tokenHash [sha256.Size]byte
	rng       domain.RandSource
}

func registerWorkerRoutes(mux *http.ServeMux, deps ServerDependencies, limits config.LimitsConfig) {
	if deps.Workers == nil || !deps.Execution.WorkerEndpointsEnabled() {
		return
	}
	rng := deps.Rand
	if rng == nil {
		rng = globalRand{}
	}
	exec := deps.Execution
	tokenHash := sha256.Sum256([]byte(exec.WorkerToken))
	exec.WorkerToken = "" // keep only the digest for the server's lifetime
	s := &workerServer{
		store:     deps.Workers,
		exec:      exec,
		limits:    limits,
		logger:    deps.Logger,
		tokenHash: tokenHash,
		rng:       rng,
	}
	mux.HandleFunc("POST /v1/workers/claim", s.auth(opClaimTasks, s.handleClaim))
	mux.HandleFunc("POST /v1/tasks/{task_id}/heartbeat", s.auth(opHeartbeat, s.handleHeartbeat))
	mux.HandleFunc("POST /v1/tasks/{task_id}/complete", s.auth(opCompleteTask, s.handleComplete))
	mux.HandleFunc("POST /v1/tasks/{task_id}/fail", s.auth(opFailTask, s.handleFail))
	mux.HandleFunc("GET /v1/tasks/{task_id}/attempts", s.auth(opListAttempts, s.handleAttempts))
}

type workerHandler func(w http.ResponseWriter, r *http.Request, reqID string, start time.Time)

// auth rejects a request with no valid worker token before any body read or
// database access. Both sides are hashed so the comparison is constant time
// and does not reveal the token length.
func (s *workerServer) auth(op string, next workerHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		reqID := s.requestID(r)
		header := r.Header.Get("Authorization")
		ok := false
		if len(header) > len(bearerPrefix) && strings.EqualFold(header[:len(bearerPrefix)], bearerPrefix) {
			got := sha256.Sum256([]byte(header[len(bearerPrefix):]))
			ok = subtle.ConstantTimeCompare(got[:], s.tokenHash[:]) == 1
		}
		if !ok {
			w.Header().Set("WWW-Authenticate", workerAuthRealm)
			ce := classifiedError{statusCode: http.StatusUnauthorized, code: "unauthorized", message: "a valid worker token is required"}
			writeError(w, reqID, ce)
			s.log(r.Context(), reqID, op, start, ce.statusCode, "", ce.code)
			return
		}
		next(w, r, reqID, start)
	}
}

type claimRequest struct {
	WorkerID  string   `json:"worker_id"`
	TaskTypes []string `json:"task_types"`
	MaxTasks  int      `json:"max_tasks"`
}

type claimedTaskResponse struct {
	TaskID         domain.UUID     `json:"task_id"`
	JobID          domain.UUID     `json:"job_id"`
	TaskType       string          `json:"task_type"`
	Payload        json.RawMessage `json:"payload"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	LeaseToken     domain.UUID     `json:"lease_token"`
	LeaseExpiresAt time.Time       `json:"lease_expires_at"`
}

type claimResponse struct {
	LeaseDurationMs     int64                 `json:"lease_duration_ms"`
	HeartbeatIntervalMs int64                 `json:"heartbeat_interval_ms"`
	Tasks               []claimedTaskResponse `json:"tasks"`
}

func (s *workerServer) handleClaim(w http.ResponseWriter, r *http.Request, reqID string, start time.Time) {
	var req claimRequest
	if ce := decodeWorkerBody(w, r, &req); ce != nil {
		s.fail(w, r, reqID, opClaimTasks, start, "", *ce)
		return
	}
	workerID, err := domain.ValidateWorkerID(req.WorkerID)
	if err != nil {
		s.fail(w, r, reqID, opClaimTasks, start, "", validationAs(err, "invalid_worker_id", "worker_id is invalid"))
		return
	}
	if s.isToken(workerID) {
		// worker_id is logged and stored, so it must never be the credential.
		s.fail(w, r, reqID, opClaimTasks, start, "", validationAs(&domain.ValidationError{Field: "worker_id", Code: "invalid_worker_id",
			Message: "worker_id must not be the worker token"}, "invalid_worker_id", "worker_id is invalid"))
		return
	}
	types, err := domain.ValidateClaimTaskTypes(req.TaskTypes, s.limits.MaxTaskTypeBytes)
	if err != nil {
		s.fail(w, r, reqID, opClaimTasks, start, "", validationAs(err, "invalid_task_types", "task_types is invalid"))
		return
	}
	if req.MaxTasks < 1 || req.MaxTasks > s.exec.ClaimMaxBatch {
		s.fail(w, r, reqID, opClaimTasks, start, "", validationAs(&domain.ValidationError{Field: "max_tasks", Code: "invalid_max_tasks",
			Message: fmt.Sprintf("max_tasks must be between 1 and %d", s.exec.ClaimMaxBatch)}, "validation_error", "request validation failed"))
		return
	}
	claimed, err := s.store.ClaimTasks(r.Context(), postgres.ClaimParams{WorkerID: workerID, TaskTypes: types, MaxTasks: req.MaxTasks, LeaseDuration: s.exec.LeaseDuration})
	if err != nil {
		s.fail(w, r, reqID, opClaimTasks, start, "", classifyWorkerError(err))
		return
	}
	resp := claimResponse{
		LeaseDurationMs:     s.exec.LeaseDuration.Milliseconds(),
		HeartbeatIntervalMs: s.exec.HeartbeatInterval.Milliseconds(),
		Tasks:               make([]claimedTaskResponse, 0, len(claimed)),
	}
	for _, c := range claimed {
		resp.Tasks = append(resp.Tasks, claimedTaskResponse{
			TaskID: c.TaskID, JobID: c.JobID, TaskType: c.TaskType, Payload: json.RawMessage(c.Payload),
			Attempt: c.Attempt, MaxAttempts: c.MaxAttempts, LeaseToken: c.LeaseToken, LeaseExpiresAt: c.LeaseExpiresAt.UTC(),
		})
	}
	writeJSON(w, http.StatusOK, reqID, resp)
	s.logClaim(r.Context(), reqID, start, workerID, len(resp.Tasks))
}

type leaseRequest struct {
	LeaseToken string `json:"lease_token"`
}

func (s *workerServer) handleHeartbeat(w http.ResponseWriter, r *http.Request, reqID string, start time.Time) {
	taskID, ok := s.taskID(w, r, reqID, opHeartbeat, start)
	if !ok {
		return
	}
	var req leaseRequest
	if ce := decodeWorkerBody(w, r, &req); ce != nil {
		s.fail(w, r, reqID, opHeartbeat, start, taskID.String(), *ce)
		return
	}
	token, ok := s.leaseToken(w, r, reqID, opHeartbeat, start, taskID, req.LeaseToken)
	if !ok {
		return
	}
	exp, err := s.store.Heartbeat(r.Context(), taskID, token, s.exec.LeaseDuration)
	if err != nil {
		s.fail(w, r, reqID, opHeartbeat, start, taskID.String(), classifyWorkerError(err))
		return
	}
	writeJSON(w, http.StatusOK, reqID, map[string]time.Time{"lease_expires_at": exp.UTC()})
	s.log(r.Context(), reqID, opHeartbeat, start, http.StatusOK, taskID.String(), "")
}

type completeRequest struct {
	LeaseToken string          `json:"lease_token"`
	Result     json.RawMessage `json:"result"`
}

type ackResponse struct {
	Status    domain.TaskState `json:"status"`
	Attempt   int              `json:"attempt"`
	NextRunAt *time.Time       `json:"next_run_at"`
	Replayed  bool             `json:"replayed"`
}

func (s *workerServer) handleComplete(w http.ResponseWriter, r *http.Request, reqID string, start time.Time) {
	taskID, ok := s.taskID(w, r, reqID, opCompleteTask, start)
	if !ok {
		return
	}
	var req completeRequest
	if ce := decodeWorkerBody(w, r, &req); ce != nil {
		s.fail(w, r, reqID, opCompleteTask, start, taskID.String(), *ce)
		return
	}
	token, ok := s.leaseToken(w, r, reqID, opCompleteTask, start, taskID, req.LeaseToken)
	if !ok {
		return
	}
	result := []byte(bytes.TrimSpace(req.Result))
	if bytes.Equal(result, []byte("null")) {
		result = nil
	}
	// Size and validity are checked by the store only for a live lease, so a
	// retried ack replays its recorded outcome whatever body it carries.
	out, err := s.store.Complete(r.Context(), postgres.CompleteParams{TaskID: taskID, LeaseToken: token, Result: result,
		MaxResultBytes: s.exec.MaxTaskResultBytes, Backoff: s.backoff})
	if err != nil {
		s.fail(w, r, reqID, opCompleteTask, start, taskID.String(), classifyWorkerError(err))
		return
	}
	s.writeAck(w, r, reqID, opCompleteTask, start, taskID, out)
}

type failRequest struct {
	LeaseToken   string `json:"lease_token"`
	Retryable    *bool  `json:"retryable"`
	ErrorCode    string `json:"error_code"`
	ErrorMessage string `json:"error_message"`
}

func (s *workerServer) handleFail(w http.ResponseWriter, r *http.Request, reqID string, start time.Time) {
	taskID, ok := s.taskID(w, r, reqID, opFailTask, start)
	if !ok {
		return
	}
	var req failRequest
	if ce := decodeWorkerBody(w, r, &req); ce != nil {
		s.fail(w, r, reqID, opFailTask, start, taskID.String(), *ce)
		return
	}
	token, ok := s.leaseToken(w, r, reqID, opFailTask, start, taskID, req.LeaseToken)
	if !ok {
		return
	}
	if req.Retryable == nil {
		s.fail(w, r, reqID, opFailTask, start, taskID.String(), validationAs(&domain.ValidationError{Field: "retryable", Code: "missing_retryable",
			Message: "retryable is required"}, "validation_error", "request validation failed"))
		return
	}
	// error_code and error_message are checked by the store only for a live
	// lease, so a retried ack replays its recorded outcome.
	out, err := s.store.FailTask(r.Context(), postgres.FailParams{TaskID: taskID, LeaseToken: token, Retryable: *req.Retryable,
		ErrorCode: req.ErrorCode, ErrorMessage: req.ErrorMessage, MaxErrorMessageBytes: s.exec.MaxErrorMessageBytes, Backoff: s.backoff})
	if err != nil {
		s.fail(w, r, reqID, opFailTask, start, taskID.String(), classifyWorkerError(err))
		return
	}
	s.writeAck(w, r, reqID, opFailTask, start, taskID, out)
}

type attemptResponse struct {
	Attempt        int                   `json:"attempt"`
	WorkerID       string                `json:"worker_id"`
	Outcome        domain.AttemptOutcome `json:"outcome"`
	StartedAt      time.Time             `json:"started_at"`
	FinishedAt     *time.Time            `json:"finished_at"`
	HeartbeatAt    *time.Time            `json:"heartbeat_at"`
	LeaseExpiresAt *time.Time            `json:"lease_expires_at"`
	ErrorCode      *string               `json:"error_code"`
	ErrorMessage   *string               `json:"error_message"`
}

func (s *workerServer) handleAttempts(w http.ResponseWriter, r *http.Request, reqID string, start time.Time) {
	taskID, ok := s.taskID(w, r, reqID, opListAttempts, start)
	if !ok {
		return
	}
	atts, err := s.store.ListTaskAttempts(r.Context(), taskID)
	if err != nil {
		s.fail(w, r, reqID, opListAttempts, start, taskID.String(), classifyWorkerError(err))
		return
	}
	out := make([]attemptResponse, 0, len(atts))
	for _, a := range atts {
		ar := attemptResponse{Attempt: a.Attempt, WorkerID: a.WorkerID, Outcome: a.Outcome, StartedAt: a.StartedAt,
			FinishedAt: a.FinishedAt, HeartbeatAt: a.HeartbeatAt, LeaseExpiresAt: a.LeaseExpiresAt}
		if a.ErrorCode != "" {
			ar.ErrorCode = &a.ErrorCode
		}
		if a.ErrorMessage != "" {
			ar.ErrorMessage = &a.ErrorMessage
		}
		out = append(out, ar)
	}
	writeJSON(w, http.StatusOK, reqID, map[string]any{"task_id": taskID, "attempts": out})
	s.log(r.Context(), reqID, opListAttempts, start, http.StatusOK, taskID.String(), "")
}

func (s *workerServer) backoff(failedAttempt int) time.Duration {
	return domain.Backoff(failedAttempt, domain.BackoffPolicy{Base: s.exec.BackoffBase, Cap: s.exec.BackoffCap}, s.rng)
}

func (s *workerServer) writeAck(w http.ResponseWriter, r *http.Request, reqID, op string, start time.Time, taskID domain.UUID, out domain.AckOutcome) {
	resp := ackResponse{Status: out.Status, Attempt: out.Attempt, NextRunAt: out.NextRunAt, Replayed: out.Replayed}
	if resp.NextRunAt != nil {
		t := resp.NextRunAt.UTC()
		resp.NextRunAt = &t
	}
	writeJSON(w, http.StatusOK, reqID, resp)
	s.log(r.Context(), reqID, op, start, http.StatusOK, taskID.String(), "")
}

func (s *workerServer) taskID(w http.ResponseWriter, r *http.Request, reqID, op string, start time.Time) (domain.UUID, bool) {
	id, err := domain.ParseUUID(r.PathValue("task_id"))
	if err != nil || id.IsZero() {
		s.fail(w, r, reqID, op, start, "", classifiedError{statusCode: http.StatusBadRequest, code: "invalid_task_id", message: "task_id must be a valid canonical UUID"})
		return domain.UUID{}, false
	}
	return id, true
}

func (s *workerServer) leaseToken(w http.ResponseWriter, r *http.Request, reqID, op string, start time.Time, taskID domain.UUID, raw string) (domain.UUID, bool) {
	tok, err := domain.ParseUUID(raw)
	if err != nil || tok.IsZero() {
		s.fail(w, r, reqID, op, start, taskID.String(), classifiedError{statusCode: http.StatusBadRequest, code: "invalid_lease_token", message: "lease_token must be a valid canonical UUID"})
		return domain.UUID{}, false
	}
	return tok, true
}

func (s *workerServer) fail(w http.ResponseWriter, r *http.Request, reqID, op string, start time.Time, taskID string, ce classifiedError) {
	writeError(w, reqID, ce)
	s.log(r.Context(), reqID, op, start, ce.statusCode, taskID, ce.code)
}

// classifyWorkerError maps execution sentinels and falls back to the shared
// store classification. Fencing outcomes never affect readiness.
func classifyWorkerError(err error) classifiedError {
	switch {
	case errors.Is(err, postgres.ErrLeaseLost):
		return classifiedError{statusCode: http.StatusConflict, code: "lease_lost", message: "the lease for this task is no longer held by this token"}
	case errors.Is(err, postgres.ErrAttemptAlreadyFinished):
		return classifiedError{statusCode: http.StatusConflict, code: "attempt_already_finished", message: "this attempt already finished with a different outcome"}
	case errors.Is(err, postgres.ErrTaskNotFound):
		return classifiedError{statusCode: http.StatusNotFound, code: "task_not_found", message: "task not found"}
	}
	var ve *domain.ValidationError
	if errors.As(err, &ve) {
		switch ve.Code {
		case "result_too_large":
			return classifiedError{statusCode: http.StatusBadRequest, code: "result_too_large", message: "result exceeds the maximum allowed size"}
		case "invalid_result":
			return classifiedError{statusCode: http.StatusBadRequest, code: "invalid_result", message: "result must be JSON that PostgreSQL jsonb can store"}
		}
		return validationAs(err, "validation_error", "request validation failed")
	}
	return classifyStoreError(err)
}

// isToken reports whether v is the worker token, by digest in constant time.
func (s *workerServer) isToken(v string) bool {
	h := sha256.Sum256([]byte(v))
	return subtle.ConstantTimeCompare(h[:], s.tokenHash[:]) == 1
}

// requestID never echoes a client X-Request-Id equal to the worker token, so
// the token cannot reach logs or response headers that way.
func (s *workerServer) requestID(r *http.Request) string {
	if id := r.Header.Get("X-Request-Id"); id != "" && s.isToken(id) {
		r.Header.Del("X-Request-Id")
	}
	return resolveRequestID(r)
}

// validationAs reports a validation error under a fixed top-level code with
// the field detail attached.
func validationAs(err error, code, message string) classifiedError {
	ce, ok := classifyValidationError(err, code, message)
	if !ok {
		return classifiedError{statusCode: http.StatusBadRequest, code: code, message: message}
	}
	ce.code, ce.message = code, message
	return ce
}

// decodeWorkerBody reads one JSON object of at most maxWorkerBody bytes and
// rejects unknown fields and trailing data.
func decodeWorkerBody(w http.ResponseWriter, r *http.Request, dst any) *classifiedError {
	if !hasJSONContentType(r.Header.Get("Content-Type")) {
		return &classifiedError{statusCode: http.StatusUnsupportedMediaType, code: "unsupported_media_type", message: "Content-Type must be application/json"}
	}
	if r.Body == nil {
		ce := invalidJSONError("request body must not be empty")
		return &ce
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWorkerBody))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return &classifiedError{statusCode: http.StatusRequestEntityTooLarge, code: "request_too_large",
				message: fmt.Sprintf("request body exceeds maximum allowed size of %d bytes", maxWorkerBody)}
		}
		ce := invalidJSONError("unable to read request body")
		return &ce
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		ce := invalidJSONError("request body must be a JSON object")
		return &ce
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		msg := "request body must be valid JSON"
		if strings.HasPrefix(err.Error(), "json: unknown field ") {
			msg = "request body contains an unknown field"
		}
		ce := invalidJSONError(msg)
		return &ce
	}
	var trailing json.RawMessage
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		ce := invalidJSONError("request body must contain a single JSON object")
		return &ce
	}
	return nil
}

// log never records tokens, payloads, results or error messages.
func (s *workerServer) log(ctx context.Context, reqID, op string, start time.Time, statusCode int, taskID, errorCategory string) {
	s.logAttrs(ctx, reqID, op, start, statusCode, errorCategory, func(attrs []slog.Attr) []slog.Attr {
		if taskID != "" {
			attrs = append(attrs, slog.String("task_id", taskID))
		}
		return attrs
	})
}

func (s *workerServer) logClaim(ctx context.Context, reqID string, start time.Time, workerID string, claimed int) {
	s.logAttrs(ctx, reqID, opClaimTasks, start, http.StatusOK, "", func(attrs []slog.Attr) []slog.Attr {
		return append(attrs, slog.String("worker_id", workerID), slog.Int("claimed", claimed))
	})
}

func (s *workerServer) logAttrs(ctx context.Context, reqID, op string, start time.Time, statusCode int, errorCategory string, extra func([]slog.Attr) []slog.Attr) {
	if s.logger == nil {
		return
	}
	attrs := []slog.Attr{
		slog.String("request_id", reqID),
		slog.String("operation", op),
		slog.Int64("duration_ms", time.Since(start).Milliseconds()),
		slog.String("outcome", outcomeForStatus(statusCode)),
		slog.Int("status_code", statusCode),
	}
	attrs = extra(attrs)
	if errorCategory != "" {
		attrs = append(attrs, slog.String("error_category", errorCategory))
	}
	level := slog.LevelInfo
	if statusCode >= 500 && statusCode != http.StatusServiceUnavailable {
		level = slog.LevelError
	} else if statusCode >= 400 {
		level = slog.LevelWarn
	}
	s.logger.LogAttrs(ctx, level, "http worker api request", attrs...)
}
