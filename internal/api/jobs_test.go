package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

type mockJobRecord struct {
	job         domain.AcceptedJob
	requestHash [32]byte
	tasks       []domain.TaskSummary
	counts      domain.TaskCounts
	status      domain.JobStatus
}

type mockJobStore struct {
	mu           sync.Mutex
	byID         map[domain.UUID]*mockJobRecord
	byIdemKey    map[string]domain.UUID
	createErr    error
	getErr       error
	listErr      error
	lastQuery    *domain.TaskListQuery
	lastSub      *domain.JobSubmission
	createdOrder []domain.UUID
}

func newMockJobStore() *mockJobStore {
	return &mockJobStore{
		byID:      make(map[domain.UUID]*mockJobRecord),
		byIdemKey: make(map[string]domain.UUID),
	}
}

func (m *mockJobStore) CreateJob(_ context.Context, sub domain.JobSubmission) (domain.AcceptedJob, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	subCopy := sub
	m.lastSub = &subCopy

	if m.createErr != nil {
		return domain.AcceptedJob{}, m.createErr
	}

	if existingID, ok := m.byIdemKey[sub.IdempotencyKey]; ok {
		rec := m.byID[existingID]
		if rec.requestHash != sub.RequestHash {
			return domain.AcceptedJob{}, ErrConflict
		}
		dedup := rec.job
		dedup.Deduplicated = true
		return dedup, nil
	}

	now := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)
	accepted := domain.AcceptedJob{
		JobID:          sub.ID,
		IdempotencyKey: sub.IdempotencyKey,
		Status:         domain.JobStatusQueued,
		TaskCount:      len(sub.Tasks),
		Deduplicated:   false,
		CreatedAt:      now,
	}

	tasks := make([]domain.TaskSummary, len(sub.Tasks))
	for i, ts := range sub.Tasks {
		tasks[i] = domain.TaskSummary{
			ID:           ts.ID,
			JobID:        sub.ID,
			TaskType:     ts.Type,
			Status:       domain.TaskStateQueued,
			AttemptCount: 0,
			MaxAttempts:  ts.MaxAttempts,
			CreatedAt:    now,
		}
	}

	m.byID[sub.ID] = &mockJobRecord{
		job:         accepted,
		requestHash: sub.RequestHash,
		tasks:       tasks,
		counts: domain.TaskCounts{
			Total:  int64(len(tasks)),
			Queued: int64(len(tasks)),
		},
		status: domain.JobStatusQueued,
	}
	m.byIdemKey[sub.IdempotencyKey] = sub.ID
	m.createdOrder = append(m.createdOrder, sub.ID)

	return accepted, nil
}

func (m *mockJobStore) GetJobProgress(_ context.Context, jobID domain.UUID) (domain.JobProgress, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.getErr != nil {
		return domain.JobProgress{}, m.getErr
	}

	rec, ok := m.byID[jobID]
	if !ok {
		return domain.JobProgress{}, ErrNotFound
	}

	return domain.JobProgress{
		JobID:           rec.job.JobID,
		IdempotencyKey:  rec.job.IdempotencyKey,
		Status:          rec.status,
		Counts:          rec.counts,
		ProgressPercent: domain.ComputeProgressPercent(rec.counts),
		CreatedAt:       rec.job.CreatedAt,
	}, nil
}

func (m *mockJobStore) ListJobTasks(_ context.Context, query domain.TaskListQuery) (domain.TasksPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	qCopy := query
	m.lastQuery = &qCopy

	if m.listErr != nil {
		return domain.TasksPage{}, m.listErr
	}

	rec, ok := m.byID[query.JobID]
	if !ok {
		return domain.TasksPage{}, ErrNotFound
	}

	filtered := make([]domain.TaskSummary, 0, len(rec.tasks))
	for _, task := range rec.tasks {
		if query.Status != nil && task.Status != *query.Status {
			continue
		}
		if query.Cursor != nil && bytes.Compare(task.ID[:], (*query.Cursor)[:]) <= 0 {
			continue
		}
		filtered = append(filtered, task)
	}

	hasMore := len(filtered) > query.Limit
	if hasMore {
		filtered = filtered[:query.Limit]
	}

	var nextCursor *domain.UUID
	if hasMore && len(filtered) > 0 {
		lastID := filtered[len(filtered)-1].ID
		nextCursor = &lastID
	}

	return domain.TasksPage{
		JobID:      query.JobID,
		Tasks:      filtered,
		NextCursor: nextCursor,
		HasMore:    hasMore,
	}, nil
}

func testLimits() config.LimitsConfig {
	cfg := config.DefaultLimitsConfig()
	cfg.MaxRequestBodyBytes = 2048
	cfg.MaxTasksPerJob = 5
	cfg.MaxTaskPayloadBytes = 256
	cfg.MaxIdempotencyKeyBytes = 64
	cfg.MaxTaskTypeBytes = 32
	cfg.DefaultPageLimit = 2
	cfg.MaxPageLimit = 10
	return cfg
}

func newTestServer(store JobStore, checker ReadinessChecker, limits config.LimitsConfig) (http.Handler, *bytes.Buffer) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	h := NewServerHandler(ServerDependencies{
		Readiness: checker,
		Jobs:      store,
		Limits:    limits,
		Logger:    logger,
	})
	return h, &logBuf
}

func assertCommonV1Headers(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	if got := w.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if got := w.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	reqID := w.Header().Get("X-Request-Id")
	if !isValidRequestID(reqID) {
		t.Fatalf("X-Request-Id = %q is invalid or missing", reqID)
	}
	return reqID
}

func decodeAPIError(t *testing.T, w *httptest.ResponseRecorder) APIErrorResponse {
	t.Helper()
	reqID := assertCommonV1Headers(t, w)
	var resp APIErrorResponse
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal APIErrorResponse failed (%q): %v", w.Body.String(), err)
	}
	if resp.Error.RequestID != reqID {
		t.Fatalf("error.request_id = %q, want %q", resp.Error.RequestID, reqID)
	}
	return resp
}

func parseLogLines(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	raw := strings.TrimSpace(buf.String())
	if raw == "" {
		return nil
	}
	lines := strings.Split(raw, "\n")
	out := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("invalid slog JSON line %q: %v", line, err)
		}
		out = append(out, entry)
	}
	return out
}

func TestServerPreservesHealthEndpoints(t *testing.T) {
	store := newMockJobStore()
	h, _ := newTestServer(store, stubReadinessChecker{fn: func(context.Context) error {
		return nil
	}}, testLimits())

	wLive := httptest.NewRecorder()
	h.ServeHTTP(wLive, httptest.NewRequest(http.MethodGet, "/health/live", nil))
	liveBody := decodeHealthBody(t, wLive)
	if wLive.Code != http.StatusOK || liveBody["status"] != "alive" {
		t.Fatalf("/health/live got %d %v", wLive.Code, liveBody)
	}

	wReady := httptest.NewRecorder()
	h.ServeHTTP(wReady, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	readyBody := decodeHealthBody(t, wReady)
	if wReady.Code != http.StatusOK || readyBody["status"] != "ready" {
		t.Fatalf("/health/ready got %d %v", wReady.Code, readyBody)
	}

	wMethod := httptest.NewRecorder()
	h.ServeHTTP(wMethod, httptest.NewRequest(http.MethodPost, "/health/live", nil))
	if wMethod.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST /health/live got %d, want 405", wMethod.Code)
	}
}

func TestRequestIDHandling(t *testing.T) {
	store := newMockJobStore()
	h, logBuf := newTestServer(store, nil, testLimits())

	t.Run("honors_valid_request_id", func(t *testing.T) {
		logBuf.Reset()
		req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
		_ = req

		body := `{"idempotency_key":"reqid-valid-1","tasks":[{"type":"email","payload":{"to":"a@example.com"}}]}`
		postReq := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
		postReq.Header.Set("Content-Type", "application/json")
		postReq.Header.Set("X-Request-Id", "trace_01.Abc-99")

		w := httptest.NewRecorder()
		h.ServeHTTP(w, postReq)

		if w.Code != http.StatusCreated {
			t.Fatalf("status = %d, body = %s", w.Code, w.Body.String())
		}
		if got := assertCommonV1Headers(t, w); got != "trace_01.Abc-99" {
			t.Fatalf("X-Request-Id = %q, want trace_01.Abc-99", got)
		}

		logs := parseLogLines(t, logBuf)
		if len(logs) != 1 || logs[0]["request_id"] != "trace_01.Abc-99" {
			t.Fatalf("unexpected logs: %v", logs)
		}
	})

	t.Run("replaces_invalid_request_ids", func(t *testing.T) {
		invalidIDs := []string{
			"",
			"has space",
			"bad/slash",
			"bad$char",
			strings.Repeat("a", 65),
		}
		for i, badID := range invalidIDs {
			req := httptest.NewRequest(http.MethodGet, "/v1/jobs/not-a-uuid", nil)
			if badID != "" {
				req.Header.Set("X-Request-Id", badID)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			errResp := decodeAPIError(t, w)
			gotID := w.Header().Get("X-Request-Id")
			if gotID == badID && badID != "" {
				t.Fatalf("case %d: invalid request id %q was not replaced", i, badID)
			}
			if _, err := domain.ParseUUID(gotID); err != nil {
				t.Fatalf("case %d: generated request id %q is not a valid UUID: %v", i, gotID, err)
			}
			if errResp.Error.RequestID != gotID {
				t.Fatalf("case %d: body request_id %q != header %q", i, errResp.Error.RequestID, gotID)
			}
		}
	})
}

func TestPostJobsSuccessIdempotencyAndConflict(t *testing.T) {
	store := newMockJobStore()
	h, logBuf := newTestServer(store, nil, testLimits())

	// 1. Initial creation via body idempotency_key -> 201 Created + Location.
	reqBody1 := `{"idempotency_key":"job-idem-1","tasks":[{"type":"send_email","payload":{"b":2,"a":1}},{"type":"webhook","payload":{"ok":true},"max_attempts":5}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(reqBody1))
	req1.Header.Set("Content-Type", "application/json; charset=utf-8")
	w1 := httptest.NewRecorder()
	h.ServeHTTP(w1, req1)

	reqID1 := assertCommonV1Headers(t, w1)
	if w1.Code != http.StatusCreated {
		t.Fatalf("POST /v1/jobs got %d, want 201 (%s)", w1.Code, w1.Body.String())
	}
	var created domain.AcceptedJob
	if err := json.Unmarshal(w1.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if created.JobID.IsZero() || created.IdempotencyKey != "job-idem-1" || created.Status != domain.JobStatusQueued || created.TaskCount != 2 || created.Deduplicated {
		t.Fatalf("unexpected created response: %+v", created)
	}
	if loc := w1.Header().Get("Location"); loc != "/v1/jobs/"+created.JobID.String() {
		t.Fatalf("Location = %q, want /v1/jobs/%s", loc, created.JobID.String())
	}

	// 2. Replay with Idempotency-Key header matching body and reordered JSON keys -> 200 OK deduplicated.
	reqBodyReplay := `{"idempotency_key":"job-idem-1","tasks":[{"type":"send_email","payload":{"a":1,"b":2}},{"type":"webhook","max_attempts":5,"payload":{"ok":true}}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(reqBodyReplay))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "job-idem-1")
	w2 := httptest.NewRecorder()
	h.ServeHTTP(w2, req2)

	assertCommonV1Headers(t, w2)
	if w2.Code != http.StatusOK {
		t.Fatalf("replay got %d, want 200 (%s)", w2.Code, w2.Body.String())
	}
	if loc := w2.Header().Get("Location"); loc != "" {
		t.Fatalf("replay should not set Location header, got %q", loc)
	}
	var replayed domain.AcceptedJob
	if err := json.Unmarshal(w2.Body.Bytes(), &replayed); err != nil {
		t.Fatalf("decode replay: %v", err)
	}
	if replayed.JobID != created.JobID || !replayed.Deduplicated {
		t.Fatalf("unexpected replay response: %+v", replayed)
	}

	// 3. Header-only Idempotency-Key -> 201 Created.
	req3 := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"tasks":[{"type":"ping","payload":{}}]}`))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Idempotency-Key", "header-only-key")
	w3 := httptest.NewRecorder()
	h.ServeHTTP(w3, req3)
	if w3.Code != http.StatusCreated {
		t.Fatalf("header-only key got %d, want 201 (%s)", w3.Code, w3.Body.String())
	}

	// 4. Conflicting Idempotency-Key header vs body -> 400 validation_error.
	req4 := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"idempotency_key":"body-key","tasks":[{"type":"ping"}]}`))
	req4.Header.Set("Content-Type", "application/json")
	req4.Header.Set("Idempotency-Key", "header-key")
	w4 := httptest.NewRecorder()
	h.ServeHTTP(w4, req4)
	err4 := decodeAPIError(t, w4)
	if w4.Code != http.StatusBadRequest || err4.Error.Code != "validation_error" {
		t.Fatalf("header/body mismatch got %d %+v", w4.Code, err4)
	}
	if len(err4.Error.Details) != 1 || err4.Error.Details[0].Code != "ambiguous_idempotency_key" {
		t.Fatalf("expected ambiguous_idempotency_key detail, got %+v", err4.Error.Details)
	}

	// 5. Same Idempotency-Key with different task payload -> 409 idempotency_conflict.
	req5 := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"idempotency_key":"job-idem-1","tasks":[{"type":"send_email","payload":{"a":999}}]}`))
	req5.Header.Set("Content-Type", "application/json")
	w5 := httptest.NewRecorder()
	h.ServeHTTP(w5, req5)
	err5 := decodeAPIError(t, w5)
	if w5.Code != http.StatusConflict || err5.Error.Code != "idempotency_conflict" {
		t.Fatalf("conflict got %d %+v", w5.Code, err5)
	}

	// Verify structured logs include request_id, operation, duration_ms, outcome, status_code, job_id, task_count.
	logs := parseLogLines(t, logBuf)
	if len(logs) != 5 {
		t.Fatalf("expected 5 log lines, got %d", len(logs))
	}
	if logs[0]["request_id"] != reqID1 || logs[0]["operation"] != "submit_job" || logs[0]["outcome"] != "created" || logs[0]["job_id"] != created.JobID.String() {
		t.Fatalf("unexpected first log entry: %v", logs[0])
	}
	if logs[0]["task_count"] != float64(2) {
		t.Fatalf("expected task_count=2 in log, got %v", logs[0]["task_count"])
	}
	if _, hasDur := logs[0]["duration_ms"]; !hasDur {
		t.Fatalf("expected duration_ms in log, got %v", logs[0])
	}
	if logs[1]["outcome"] != "deduplicated" {
		t.Fatalf("expected replay outcome=deduplicated, got %v", logs[1]["outcome"])
	}
	if logs[4]["outcome"] != "conflict" || logs[4]["error_category"] != "idempotency_conflict" {
		t.Fatalf("expected conflict log entry, got %v", logs[4])
	}
}

func TestPostJobsContentTypeAndSizeChecks(t *testing.T) {
	limits := testLimits()
	limits.MaxRequestBodyBytes = 1024
	store := newMockJobStore()
	h, _ := newTestServer(store, nil, limits)

	t.Run("415_unsupported_media_type", func(t *testing.T) {
		for _, ct := range []string{"", "text/plain", "application/xml", "invalid/content/type"} {
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"idempotency_key":"k","tasks":[{"type":"t"}]}`))
			if ct != "" {
				req.Header.Set("Content-Type", ct)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			errResp := decodeAPIError(t, w)
			if w.Code != http.StatusUnsupportedMediaType || errResp.Error.Code != "unsupported_media_type" {
				t.Fatalf("Content-Type %q: got %d %+v", ct, w.Code, errResp)
			}
		}
	})

	t.Run("413_exact_limit_plus_one", func(t *testing.T) {
		// Construct a valid-prefix JSON body of exact size 1024 vs 1025 bytes.
		prefix := `{"idempotency_key":"size-test","tasks":[{"type":"t","payload":{"pad":"`
		suffix := `"}}]}`

		exactPadLen := int(limits.MaxRequestBodyBytes) - len(prefix) - len(suffix)
		exactBody := prefix + strings.Repeat("x", exactPadLen) + suffix
		if int64(len(exactBody)) != limits.MaxRequestBodyBytes {
			t.Fatalf("test setup error: exactBody len=%d, want %d", len(exactBody), limits.MaxRequestBodyBytes)
		}

		reqExact := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(exactBody))
		reqExact.Header.Set("Content-Type", "application/json")
		wExact := httptest.NewRecorder()
		h.ServeHTTP(wExact, reqExact)
		if wExact.Code == http.StatusRequestEntityTooLarge {
			t.Fatalf("exact limit (%d bytes) unexpectedly returned 413: %s", len(exactBody), wExact.Body.String())
		}

		tooLargeBody := prefix + strings.Repeat("x", exactPadLen+1) + suffix
		if int64(len(tooLargeBody)) != limits.MaxRequestBodyBytes+1 {
			t.Fatalf("test setup error: tooLargeBody len=%d, want %d", len(tooLargeBody), limits.MaxRequestBodyBytes+1)
		}

		reqLarge := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(tooLargeBody))
		reqLarge.Header.Set("Content-Type", "application/json")
		wLarge := httptest.NewRecorder()
		h.ServeHTTP(wLarge, reqLarge)

		errResp := decodeAPIError(t, wLarge)
		if wLarge.Code != http.StatusRequestEntityTooLarge || errResp.Error.Code != "request_too_large" {
			t.Fatalf("limit+1 body got %d %+v", wLarge.Code, errResp)
		}
	})
}

func TestPostJobsInvalidJSONAndValidationErrors(t *testing.T) {
	limits := testLimits()
	store := newMockJobStore()
	h, _ := newTestServer(store, nil, limits)

	invalidJSONCases := []struct {
		name string
		body string
	}{
		{"empty_body", ""},
		{"whitespace_only", "   \n\t  "},
		{"null_body", "null"},
		{"array_body", "[]"},
		{"malformed_json", `{"idempotency_key":"k","tasks":[`},
		{"trailing_json_object", `{"idempotency_key":"k","tasks":[{"type":"t"}]} {"extra":1}`},
		{"trailing_garbage", `{"idempotency_key":"k","tasks":[{"type":"t"}]} trailing`},
		{"unknown_top_field", `{"idempotency_key":"k","unknown_field":"secret","tasks":[{"type":"t"}]}`},
		{"unknown_task_field", `{"idempotency_key":"k","tasks":[{"type":"t","extra":"bad"}]}`},
		{"type_mismatch", `{"idempotency_key":123,"tasks":[{"type":"t"}]}`},
	}

	for _, tc := range invalidJSONCases {
		t.Run("invalid_json/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			errResp := decodeAPIError(t, w)
			if w.Code != http.StatusBadRequest || errResp.Error.Code != "invalid_json" {
				t.Fatalf("%s: got %d %+v", tc.name, w.Code, errResp)
			}
		})
	}

	validationCases := []struct {
		name       string
		body       string
		detailCode string
	}{
		{
			name:       "missing_idempotency_key",
			body:       `{"tasks":[{"type":"email"}]}`,
			detailCode: "missing_idempotency_key",
		},
		{
			name:       "empty_tasks",
			body:       `{"idempotency_key":"v1","tasks":[]}`,
			detailCode: "empty_tasks",
		},
		{
			name: "too_many_tasks",
			body: `{"idempotency_key":"v2","tasks":[` +
				`{"type":"t"},{"type":"t"},{"type":"t"},{"type":"t"},{"type":"t"},{"type":"t"}]}`,
			detailCode: "too_many_tasks",
		},
		{
			name:       "missing_task_type",
			body:       `{"idempotency_key":"v3","tasks":[{"type":"  "}]}`,
			detailCode: "missing_task_type",
		},
		{
			name:       "task_type_too_long",
			body:       fmt.Sprintf(`{"idempotency_key":"v4","tasks":[{"type":%q}]}`, strings.Repeat("a", limits.MaxTaskTypeBytes+1)),
			detailCode: "task_type_too_long",
		},
		{
			name:       "max_attempts_too_low",
			body:       `{"idempotency_key":"v5","tasks":[{"type":"t","max_attempts":0}]}`,
			detailCode: "invalid_max_attempts",
		},
		{
			name:       "max_attempts_too_high",
			body:       `{"idempotency_key":"v6","tasks":[{"type":"t","max_attempts":101}]}`,
			detailCode: "invalid_max_attempts",
		},
		{
			name:       "oversized_payload",
			body:       fmt.Sprintf(`{"idempotency_key":"v7","tasks":[{"type":"t","payload":{"k":%q}}]}`, strings.Repeat("z", limits.MaxTaskPayloadBytes)),
			detailCode: "payload_too_large",
		},
		{
			name:       "nul_escape_in_payload",
			body:       `{"idempotency_key":"v8","tasks":[{"type":"t","payload":{"s":"abc\u0000def"}}]}`,
			detailCode: "invalid_payload",
		},
	}

	for _, tc := range validationCases {
		t.Run("validation/"+tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			errResp := decodeAPIError(t, w)
			if w.Code != http.StatusBadRequest || errResp.Error.Code != "validation_error" {
				t.Fatalf("%s: got %d %+v", tc.name, w.Code, errResp)
			}
			if len(errResp.Error.Details) != 1 || errResp.Error.Details[0].Code != tc.detailCode {
				t.Fatalf("%s: details = %+v, want code=%s", tc.name, errResp.Error.Details, tc.detailCode)
			}
		})
	}
}

func TestGetJobProgressAndMixedStates(t *testing.T) {
	store := newMockJobStore()
	h, logBuf := newTestServer(store, nil, testLimits())

	t.Run("invalid_uuid_returns_400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/not-a-uuid", nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		errResp := decodeAPIError(t, w)
		if w.Code != http.StatusBadRequest || errResp.Error.Code != "invalid_job_id" {
			t.Fatalf("got %d %+v", w.Code, errResp)
		}
	})

	t.Run("unknown_uuid_returns_404", func(t *testing.T) {
		id, _ := domain.NewUUIDv7()
		req := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id.String(), nil)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)

		errResp := decodeAPIError(t, w)
		if w.Code != http.StatusNotFound || errResp.Error.Code != "job_not_found" {
			t.Fatalf("got %d %+v", w.Code, errResp)
		}
	})

	t.Run("mixed_task_states_and_flat_json_schema", func(t *testing.T) {
		jobID, _ := domain.NewUUIDv7()
		createdAt := time.Date(2026, 12, 9, 12, 30, 0, 0, time.UTC)

		cases := []struct {
			name       string
			counts     domain.TaskCounts
			wantStatus domain.JobStatus
			wantPct    float64
		}{
			{
				name:       "queued",
				counts:     domain.TaskCounts{Total: 4, Queued: 4},
				wantStatus: domain.JobStatusQueued,
				wantPct:    0,
			},
			{
				name:       "running",
				counts:     domain.TaskCounts{Total: 5, Queued: 1, Running: 1, RetryWait: 1, Succeeded: 1, Failed: 1},
				wantStatus: domain.JobStatusRunning,
				wantPct:    40,
			},
			{
				name:       "succeeded",
				counts:     domain.TaskCounts{Total: 3, Succeeded: 3},
				wantStatus: domain.JobStatusSucceeded,
				wantPct:    100,
			},
			{
				name:       "failed",
				counts:     domain.TaskCounts{Total: 3, Failed: 3},
				wantStatus: domain.JobStatusFailed,
				wantPct:    100,
			},
			{
				name:       "partially_failed",
				counts:     domain.TaskCounts{Total: 4, Succeeded: 3, Failed: 1},
				wantStatus: domain.JobStatusPartiallyFailed,
				wantPct:    100,
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				logBuf.Reset()
				store.mu.Lock()
				store.byID[jobID] = &mockJobRecord{
					job: domain.AcceptedJob{
						JobID:          jobID,
						IdempotencyKey: "progress-" + tc.name,
						Status:         tc.wantStatus,
						TaskCount:      int(tc.counts.Total),
						CreatedAt:      createdAt,
					},
					counts: tc.counts,
					status: domain.DeriveJobStatus(tc.counts),
				}
				store.mu.Unlock()

				req := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID.String(), nil)
				w := httptest.NewRecorder()
				h.ServeHTTP(w, req)

				assertCommonV1Headers(t, w)
				if w.Code != http.StatusOK {
					t.Fatalf("got %d (%s)", w.Code, w.Body.String())
				}

				var body map[string]any
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
					t.Fatalf("unmarshal: %v", err)
				}
				if _, nested := body["counts"]; nested {
					t.Fatalf("response must flatten counts, got nested counts: %v", body)
				}
				if body["job_id"] != jobID.String() ||
					body["idempotency_key"] != "progress-"+tc.name ||
					body["status"] != string(tc.wantStatus) ||
					body["total_tasks"] != float64(tc.counts.Total) ||
					body["queued_tasks"] != float64(tc.counts.Queued) ||
					body["running_tasks"] != float64(tc.counts.Running) ||
					body["retry_wait_tasks"] != float64(tc.counts.RetryWait) ||
					body["succeeded_tasks"] != float64(tc.counts.Succeeded) ||
					body["failed_tasks"] != float64(tc.counts.Failed) ||
					body["progress_percent"] != tc.wantPct {
					t.Fatalf("unexpected progress JSON: %v", body)
				}

				logs := parseLogLines(t, logBuf)
				if len(logs) != 1 || logs[0]["operation"] != "get_job" || logs[0]["job_id"] != jobID.String() {
					t.Fatalf("unexpected get_job log: %v", logs)
				}
			})
		}
	})
}

func TestListJobTasksPaginationAndSecurity(t *testing.T) {
	store := newMockJobStore()
	limits := testLimits()
	limits.DefaultPageLimit = 2
	limits.MaxPageLimit = 5
	h, logBuf := newTestServer(store, nil, limits)

	jobID, _ := domain.NewUUIDv7()
	taskIDs, _ := domain.NewBatchUUIDv7(5)
	now := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)

	store.byID[jobID] = &mockJobRecord{
		job: domain.AcceptedJob{
			JobID:          jobID,
			IdempotencyKey: "tasks-job",
			Status:         domain.JobStatusRunning,
			TaskCount:      5,
			CreatedAt:      now,
		},
		tasks: []domain.TaskSummary{
			{ID: taskIDs[0], JobID: jobID, TaskType: "email", Status: domain.TaskStateSucceeded, AttemptCount: 1, MaxAttempts: 3, FinishedAt: &now, CreatedAt: now},
			{ID: taskIDs[1], JobID: jobID, TaskType: "email", Status: domain.TaskStateFailed, AttemptCount: 3, MaxAttempts: 3, FinishedAt: &now, CreatedAt: now},
			{ID: taskIDs[2], JobID: jobID, TaskType: "email", Status: domain.TaskStateSucceeded, AttemptCount: 1, MaxAttempts: 3, FinishedAt: &now, CreatedAt: now},
			{ID: taskIDs[3], JobID: jobID, TaskType: "webhook", Status: domain.TaskStateQueued, AttemptCount: 0, MaxAttempts: 3, CreatedAt: now},
			{ID: taskIDs[4], JobID: jobID, TaskType: "email", Status: domain.TaskStateSucceeded, AttemptCount: 1, MaxAttempts: 3, FinishedAt: &now, CreatedAt: now},
		},
	}

	t.Run("query_validation_errors", func(t *testing.T) {
		badRequests := []struct {
			url      string
			wantCode string
		}{
			{"/v1/jobs/bad-uuid/tasks", "invalid_job_id"},
			{"/v1/jobs/" + jobID.String() + "/tasks?status=bogus", "invalid_query"},
			{"/v1/jobs/" + jobID.String() + "/tasks?cursor=bad-cursor", "invalid_query"},
			{"/v1/jobs/" + jobID.String() + "/tasks?limit=0", "invalid_query"},
			{"/v1/jobs/" + jobID.String() + "/tasks?limit=6", "invalid_query"},
			{"/v1/jobs/" + jobID.String() + "/tasks?limit=abc", "invalid_query"},
		}

		for _, tc := range badRequests {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.url, nil))
			errResp := decodeAPIError(t, w)
			if w.Code != http.StatusBadRequest || errResp.Error.Code != tc.wantCode {
				t.Fatalf("%s: got %d %+v, want 400 %s", tc.url, w.Code, errResp, tc.wantCode)
			}
		}
	})

	t.Run("not_found_returns_404", func(t *testing.T) {
		missingID, _ := domain.NewUUIDv7()
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/v1/jobs/"+missingID.String()+"/tasks", nil))
		errResp := decodeAPIError(t, w)
		if w.Code != http.StatusNotFound || errResp.Error.Code != "job_not_found" {
			t.Fatalf("got %d %+v", w.Code, errResp)
		}
	})

	t.Run("paginated_filtered_and_no_payload_or_lease_token", func(t *testing.T) {
		logBuf.Reset()

		// Page 1: status=succeeded with default limit=2 -> returns taskIDs[0], taskIDs[2], has_more=true.
		w1 := httptest.NewRecorder()
		h.ServeHTTP(w1, httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID.String()+"/tasks?status=succeeded", nil))
		assertCommonV1Headers(t, w1)
		if w1.Code != http.StatusOK {
			t.Fatalf("page 1 got %d %s", w1.Code, w1.Body.String())
		}

		var page1 map[string]any
		if err := json.Unmarshal(w1.Body.Bytes(), &page1); err != nil {
			t.Fatalf("decode page1: %v", err)
		}
		if page1["has_more"] != true || page1["next_cursor"] != taskIDs[2].String() {
			t.Fatalf("unexpected page1 metadata: %v", page1)
		}
		tasks1 := page1["tasks"].([]any)
		if len(tasks1) != 2 {
			t.Fatalf("expected 2 tasks on page 1, got %d", len(tasks1))
		}
		for _, item := range tasks1 {
			m := item.(map[string]any)
			if _, ok := m["payload"]; ok {
				t.Fatalf("task summary leaked payload field: %v", m)
			}
			if _, ok := m["lease_token"]; ok {
				t.Fatalf("task summary leaked lease_token field: %v", m)
			}
		}

		// Page 2: with cursor from page 1 -> returns taskIDs[4], has_more=false.
		w2 := httptest.NewRecorder()
		h.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID.String()+"/tasks?status=succeeded&cursor="+taskIDs[2].String()+"&limit=2", nil))
		if w2.Code != http.StatusOK {
			t.Fatalf("page 2 got %d %s", w2.Code, w2.Body.String())
		}
		var page2 map[string]any
		if err := json.Unmarshal(w2.Body.Bytes(), &page2); err != nil {
			t.Fatalf("decode page2: %v", err)
		}
		if page2["has_more"] != false {
			t.Fatalf("expected has_more=false, got %v", page2["has_more"])
		}
		if _, hasCursor := page2["next_cursor"]; hasCursor {
			t.Fatalf("expected no next_cursor on final page, got %v", page2["next_cursor"])
		}
		tasks2 := page2["tasks"].([]any)
		if len(tasks2) != 1 || tasks2[0].(map[string]any)["id"] != taskIDs[4].String() {
			t.Fatalf("unexpected page2 tasks: %v", tasks2)
		}

		// Empty result: retry_wait -> tasks is [] (never null).
		wEmpty := httptest.NewRecorder()
		h.ServeHTTP(wEmpty, httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID.String()+"/tasks?status=retry_wait", nil))
		if wEmpty.Code != http.StatusOK {
			t.Fatalf("empty page got %d %s", wEmpty.Code, wEmpty.Body.String())
		}
		if !strings.Contains(wEmpty.Body.String(), `"tasks":[]`) {
			t.Fatalf("expected empty JSON array \"tasks\":[], got %s", wEmpty.Body.String())
		}

		logs := parseLogLines(t, logBuf)
		if len(logs) != 3 || logs[0]["operation"] != "list_job_tasks" || logs[0]["task_count"] != float64(2) {
			t.Fatalf("unexpected list_job_tasks logs: %v", logs)
		}
	})
}

func TestStoreErrorSanitizationAndNoSecretLeakage(t *testing.T) {
	secretPayload := "SECRET_PAYLOAD_DO_NOT_LOG_12345"
	secretDBErr := "postgres://dbadmin:supersecretpw@prod-pg.internal:5432/flowcore?sslmode=require SELECT * FROM flowcore.tasks"

	errCases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "database_unavailable",
			err:        postgres.NewError("create_job", postgres.ReasonDatabaseUnavailable, "", true, fmt.Errorf("%s", secretDBErr)),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "database_unavailable",
		},
		{
			name:       "database_timeout",
			err:        postgres.NewError("create_job", postgres.ReasonDatabaseTimeout, "57014", false, fmt.Errorf("%s", secretDBErr)),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "database_timeout",
		},
		{
			name:       "shutting_down",
			err:        postgres.NewError("create_job", postgres.ReasonShuttingDown, "", false, postgres.ErrShuttingDown),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "shutting_down",
		},
		{
			name:       "permission_denied",
			err:        postgres.NewError("create_job", postgres.ReasonPermissionDenied, "42501", false, fmt.Errorf("%s", secretDBErr)),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "service_unavailable",
		},
		{
			name:       "schema_missing",
			err:        postgres.NewError("create_job", postgres.ReasonSchemaMissing, "42P01", false, fmt.Errorf("%s", secretDBErr)),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "service_unavailable",
		},
		{
			name:       "unexpected_internal_error",
			err:        errors.New("raw internal panic detail: " + secretDBErr),
			wantStatus: http.StatusInternalServerError,
			wantCode:   "internal_error",
		},
	}

	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMockJobStore()
			store.createErr = tc.err
			h, logBuf := newTestServer(store, nil, testLimits())

			body := fmt.Sprintf(`{"idempotency_key":"sec-%s","tasks":[{"type":"email","payload":{"secret":%q}}]}`, tc.name, secretPayload)
			req := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)

			errResp := decodeAPIError(t, w)
			if w.Code != tc.wantStatus || errResp.Error.Code != tc.wantCode {
				t.Fatalf("%s: got %d %+v, want %d %s", tc.name, w.Code, errResp, tc.wantStatus, tc.wantCode)
			}

			combined := w.Body.String() + "\n" + logBuf.String()
			for _, forbidden := range []string{
				secretPayload,
				"dbadmin",
				"supersecretpw",
				"prod-pg.internal",
				"SELECT * FROM",
				"raw internal panic detail",
			} {
				if strings.Contains(combined, forbidden) {
					t.Fatalf("%s: response or log leaked %q:\n%s", tc.name, forbidden, combined)
				}
			}

			logs := parseLogLines(t, logBuf)
			if len(logs) != 1 || logs[0]["error_category"] != tc.wantCode || logs[0]["operation"] != "submit_job" {
				t.Fatalf("%s: unexpected log entry: %v", tc.name, logs)
			}
		})
	}

	t.Run("nil_job_store_returns_503_service_unavailable", func(t *testing.T) {
		h, logBuf := newTestServer(nil, nil, testLimits())
		id, _ := domain.NewUUIDv7()

		requests := []*http.Request{
			func() *http.Request {
				r := httptest.NewRequest(http.MethodPost, "/v1/jobs", strings.NewReader(`{"idempotency_key":"nil-store","tasks":[{"type":"email","payload":{"secret":"`+secretPayload+`"}}]}`))
				r.Header.Set("Content-Type", "application/json")
				return r
			}(),
			httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id.String(), nil),
			httptest.NewRequest(http.MethodGet, "/v1/jobs/"+id.String()+"/tasks", nil),
		}

		for _, req := range requests {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, req)
			errResp := decodeAPIError(t, w)
			if w.Code != http.StatusServiceUnavailable || errResp.Error.Code != "service_unavailable" {
				t.Fatalf("%s %s: got %d %+v", req.Method, req.URL.Path, w.Code, errResp)
			}
		}

		combined := logBuf.String()
		if strings.Contains(combined, secretPayload) {
			t.Fatalf("nil store log leaked payload: %s", combined)
		}
		logs := parseLogLines(t, logBuf)
		if len(logs) != 3 {
			t.Fatalf("expected 3 logs, got %d", len(logs))
		}
		ops := []string{logs[0]["operation"].(string), logs[1]["operation"].(string), logs[2]["operation"].(string)}
		wantOps := []string{"submit_job", "get_job", "list_job_tasks"}
		if !slices.Equal(ops, wantOps) {
			t.Fatalf("logged operations = %v, want %v", ops, wantOps)
		}
	})
}
