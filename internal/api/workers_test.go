package api

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

const testWorkerToken = "WORKER-TOKEN-SENTINEL-0123456789abcdef"

type fakeWorkerStore struct {
	mu        sync.Mutex
	calls     int
	err       error
	claimed   []domain.ClaimedTask
	ack       domain.AckOutcome
	attempts  []domain.TaskAttempt
	lastClaim postgres.ClaimParams
	lastFail  postgres.FailParams
	lastRes   []byte
	resultSet bool
	// replay makes acks return f.ack without body checks, like a store replay.
	replay        bool
	lastMaxResult int
}

func (f *fakeWorkerStore) hit() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.err
}

func (f *fakeWorkerStore) ClaimTasks(_ context.Context, p postgres.ClaimParams) ([]domain.ClaimedTask, error) {
	f.lastClaim = p
	return f.claimed, f.hit()
}

func (f *fakeWorkerStore) Heartbeat(context.Context, domain.UUID, domain.UUID, time.Duration) (time.Time, error) {
	return time.Date(2026, 12, 13, 6, 0, 0, 0, time.UTC), f.hit()
}

// Complete and FailTask check bodies the way the real store does for a live
// lease, so the handler's error mapping is exercised end to end.
func (f *fakeWorkerStore) Complete(_ context.Context, p postgres.CompleteParams) (domain.AckOutcome, error) {
	f.lastRes, f.resultSet, f.lastMaxResult = p.Result, true, p.MaxResultBytes
	if err := f.hit(); err != nil || f.replay {
		return f.ack, err
	}
	if len(p.Result) > p.MaxResultBytes {
		return domain.AckOutcome{}, &domain.ValidationError{Field: "result", Code: "result_too_large", Message: "too large"}
	}
	return f.ack, nil
}

func (f *fakeWorkerStore) FailTask(_ context.Context, p postgres.FailParams) (domain.AckOutcome, error) {
	f.lastFail = p
	if err := f.hit(); err != nil || f.replay {
		return f.ack, err
	}
	if err := domain.ValidateErrorCode(p.ErrorCode); err != nil {
		return domain.AckOutcome{}, err
	}
	if err := domain.ValidateErrorMessage(p.ErrorMessage, p.MaxErrorMessageBytes); err != nil {
		return domain.AckOutcome{}, err
	}
	return f.ack, nil
}

func (f *fakeWorkerStore) ListTaskAttempts(context.Context, domain.UUID) ([]domain.TaskAttempt, error) {
	return f.attempts, f.hit()
}

func testExecConfig() config.ExecutionConfig {
	c := config.DefaultExecutionConfig()
	c.WorkerToken = testWorkerToken
	return c
}

func newWorkerTestHandler(store WorkerStore, exec config.ExecutionConfig, log *slog.Logger) http.Handler {
	return NewServerHandler(ServerDependencies{Workers: store, Execution: exec, Logger: log})
}

func mustUUID(t *testing.T) domain.UUID {
	t.Helper()
	id, err := domain.NewUUIDv4()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func doWorker(t *testing.T, h http.Handler, method, path, auth, body string) (*httptest.ResponseRecorder, APIErrorResponse) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var e APIErrorResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &e)
	return rec, e
}

func TestWorkerEndpointsDisabledWithoutToken(t *testing.T) {
	store := &fakeWorkerStore{}
	h := newWorkerTestHandler(store, config.DefaultExecutionConfig(), nil)
	rec, _ := doWorker(t, h, http.MethodPost, "/v1/workers/claim", "Bearer "+testWorkerToken, `{}`)
	if rec.Code != http.StatusNotFound || store.calls != 0 {
		t.Fatalf("disabled claim = %d (calls %d), want 404 and no store call", rec.Code, store.calls)
	}
}

func TestWorkerAuthRejectsBeforeStore(t *testing.T) {
	task := mustUUID(t).String()
	paths := []struct{ method, path string }{
		{http.MethodPost, "/v1/workers/claim"},
		{http.MethodPost, "/v1/tasks/" + task + "/heartbeat"},
		{http.MethodPost, "/v1/tasks/" + task + "/complete"},
		{http.MethodPost, "/v1/tasks/" + task + "/fail"},
		{http.MethodGet, "/v1/tasks/" + task + "/attempts"},
	}
	bad := []string{"", "Basic " + testWorkerToken, "Bearer", "Bearer ", "Bearer wrong", "Bearer " + testWorkerToken + "x", "Bearer " + testWorkerToken[:len(testWorkerToken)-1], testWorkerToken}
	store := &fakeWorkerStore{}
	h := newWorkerTestHandler(store, testExecConfig(), nil)
	for _, p := range paths {
		for _, auth := range bad {
			rec, e := doWorker(t, h, p.method, p.path, auth, `{"lease_token":"x"}`)
			if rec.Code != http.StatusUnauthorized || e.Error.Code != "unauthorized" || rec.Header().Get("WWW-Authenticate") == "" {
				t.Fatalf("%s %s auth %q = %d %q, want 401 unauthorized", p.method, p.path, auth, rec.Code, e.Error.Code)
			}
		}
	}
	if store.calls != 0 {
		t.Fatalf("store called %d times on unauthorized requests", store.calls)
	}
	// Scheme matching is case-insensitive.
	rec, _ := doWorker(t, h, http.MethodGet, "/v1/tasks/"+task+"/attempts", "bearer "+testWorkerToken, "")
	if rec.Code != http.StatusOK {
		t.Fatalf("lower-case bearer = %d, want 200", rec.Code)
	}
}

func TestWorkerClaimShapeAndParams(t *testing.T) {
	store := &fakeWorkerStore{}
	h := newWorkerTestHandler(store, testExecConfig(), nil)
	auth := "Bearer " + testWorkerToken
	rec, _ := doWorker(t, h, http.MethodPost, "/v1/workers/claim", auth, `{"worker_id":" w-1 ","task_types":[" synthetic "],"max_tasks":8}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"tasks":[]`) || !strings.Contains(rec.Body.String(), `"lease_duration_ms":30000`) || !strings.Contains(rec.Body.String(), `"heartbeat_interval_ms":10000`) {
		t.Fatalf("empty claim = %d %s", rec.Code, rec.Body.String())
	}
	if store.lastClaim.WorkerID != "w-1" || store.lastClaim.TaskTypes[0] != "synthetic" || store.lastClaim.MaxTasks != 8 || store.lastClaim.LeaseDuration != 30*time.Second {
		t.Fatalf("claim params = %+v", store.lastClaim)
	}
	task, job, tok := mustUUID(t), mustUUID(t), mustUUID(t)
	store.claimed = []domain.ClaimedTask{{TaskID: task, JobID: job, TaskType: "synthetic", Payload: []byte(`{"a":1}`), Attempt: 1, MaxAttempts: 3, LeaseToken: tok, LeaseExpiresAt: time.Now()}}
	rec, _ = doWorker(t, h, http.MethodPost, "/v1/workers/claim", auth, `{"worker_id":"w","task_types":["synthetic"],"max_tasks":1}`)
	var resp claimResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || len(resp.Tasks) != 1 || resp.Tasks[0].LeaseToken != tok || string(resp.Tasks[0].Payload) != `{"a":1}` {
		t.Fatalf("claim response = %s (%v)", rec.Body.String(), err)
	}
}

func TestWorkerRequestValidation(t *testing.T) {
	task := mustUUID(t).String()
	tok := mustUUID(t).String()
	auth := "Bearer " + testWorkerToken
	exec := testExecConfig()
	big := `"` + strings.Repeat("r", exec.MaxTaskResultBytes) + `"`
	cases := []struct {
		name, method, path, body string
		status                   int
		code                     string
	}{
		{"worker_id_empty", "POST", "/v1/workers/claim", `{"worker_id":"","task_types":["a"],"max_tasks":1}`, 400, "invalid_worker_id"},
		{"worker_id_control", "POST", "/v1/workers/claim", "{\"worker_id\":\"a\\u0001\",\"task_types\":[\"a\"],\"max_tasks\":1}", 400, "invalid_worker_id"},
		{"types_empty", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":[],"max_tasks":1}`, 400, "invalid_task_types"},
		{"types_dup", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":["a"," a"],"max_tasks":1}`, 400, "invalid_task_types"},
		{"types_blank", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":[" "],"max_tasks":1}`, 400, "invalid_task_types"},
		{"max_zero", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":["a"],"max_tasks":0}`, 400, "validation_error"},
		{"max_over", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":["a"],"max_tasks":33}`, 400, "validation_error"},
		{"unknown_field", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":["a"],"max_tasks":1,"x":1}`, 400, "invalid_json"},
		{"trailing", "POST", "/v1/workers/claim", `{"worker_id":"w","task_types":["a"],"max_tasks":1}{}`, 400, "invalid_json"},
		{"bad_task_id", "POST", "/v1/tasks/nope/heartbeat", `{"lease_token":"` + tok + `"}`, 400, "invalid_task_id"},
		{"bad_lease_token", "POST", "/v1/tasks/" + task + "/heartbeat", `{"lease_token":"nope"}`, 400, "invalid_lease_token"},
		{"missing_lease_token", "POST", "/v1/tasks/" + task + "/complete", `{}`, 400, "invalid_lease_token"},
		{"result_too_large", "POST", "/v1/tasks/" + task + "/complete", `{"lease_token":"` + tok + `","result":` + big + `}`, 400, "result_too_large"},
		{"missing_retryable", "POST", "/v1/tasks/" + task + "/fail", `{"lease_token":"` + tok + `","error_code":"x"}`, 400, "validation_error"},
		{"missing_error_code", "POST", "/v1/tasks/" + task + "/fail", `{"lease_token":"` + tok + `","retryable":false}`, 400, "validation_error"},
		{"bad_error_code", "POST", "/v1/tasks/" + task + "/fail", `{"lease_token":"` + tok + `","retryable":false,"error_code":"Bad Code"}`, 400, "validation_error"},
		{"long_error_message", "POST", "/v1/tasks/" + task + "/fail", `{"lease_token":"` + tok + `","retryable":false,"error_code":"x","error_message":"` + strings.Repeat("m", 1025) + `"}`, 400, "validation_error"},
		{"worker_id_is_token", "POST", "/v1/workers/claim", `{"worker_id":"` + testWorkerToken + `","task_types":["a"],"max_tasks":1}`, 400, "invalid_worker_id"},
		{"bad_attempts_id", "GET", "/v1/tasks/nope/attempts", "", 400, "invalid_task_id"},
		{"body_too_large", "POST", "/v1/tasks/" + task + "/complete", `{"lease_token":"` + tok + `","result":"` + strings.Repeat("r", maxWorkerBody) + `"}`, 413, "request_too_large"},
	}
	storeChecked := map[string]bool{"result_too_large": true, "missing_error_code": true, "bad_error_code": true, "long_error_message": true}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeWorkerStore{}
			h := newWorkerTestHandler(store, exec, nil)
			rec, e := doWorker(t, h, tc.method, tc.path, auth, tc.body)
			if rec.Code != tc.status || e.Error.Code != tc.code {
				t.Fatalf("= %d %q, want %d %q (%s)", rec.Code, e.Error.Code, tc.status, tc.code, rec.Body.String())
			}
			// Body fields are checked by the store under a live lease, so a
			// retried ack can still replay; everything else never reaches it.
			want := 0
			if storeChecked[tc.name] {
				want = 1
			}
			if store.calls != want {
				t.Fatalf("store calls = %d, want %d", store.calls, want)
			}
		})
	}
	t.Run("media_type", func(t *testing.T) {
		h := newWorkerTestHandler(&fakeWorkerStore{}, exec, nil)
		req := httptest.NewRequest("POST", "/v1/workers/claim", strings.NewReader(`{}`))
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnsupportedMediaType {
			t.Fatalf("= %d, want 415", rec.Code)
		}
	})
}

// PHASE_04.md §5.7: the 401/404/409/503 mapping of store outcomes.
func TestWorkerStoreErrorMapping(t *testing.T) {
	task := mustUUID(t).String()
	tok := mustUUID(t).String()
	auth := "Bearer " + testWorkerToken
	endpoints := []struct{ method, path, body string }{
		{"POST", "/v1/workers/claim", `{"worker_id":"w","task_types":["a"],"max_tasks":1}`},
		{"POST", "/v1/tasks/" + task + "/heartbeat", `{"lease_token":"` + tok + `"}`},
		{"POST", "/v1/tasks/" + task + "/complete", `{"lease_token":"` + tok + `"}`},
		{"POST", "/v1/tasks/" + task + "/fail", `{"lease_token":"` + tok + `","retryable":false,"error_code":"x"}`},
		{"GET", "/v1/tasks/" + task + "/attempts", ""},
	}
	errs := []struct {
		err    error
		status int
		code   string
	}{
		{postgres.ErrLeaseLost, 409, "lease_lost"},
		{postgres.ErrAttemptAlreadyFinished, 409, "attempt_already_finished"},
		{postgres.ErrTaskNotFound, 404, "task_not_found"},
		{&domain.ValidationError{Field: "result", Code: "result_too_large", Message: "m"}, 400, "result_too_large"},
		{&domain.ValidationError{Field: "result", Code: "invalid_result", Message: "m"}, 400, "invalid_result"},
		{&domain.ValidationError{Field: "error_code", Code: "invalid_error_code", Message: "m"}, 400, "validation_error"},
		{postgres.NewError("op", postgres.ReasonDatabaseUnavailable, "", true, postgres.ErrDatabaseUnavailable), 503, "database_unavailable"},
		{postgres.NewError("op", postgres.ReasonDatabaseTimeout, "", true, postgres.ErrDatabaseTimeout), 503, "database_timeout"},
		{postgres.NewError("op", postgres.ReasonShuttingDown, "", false, postgres.ErrShuttingDown), 503, "shutting_down"},
	}
	for _, ep := range endpoints {
		for _, e := range errs {
			h := newWorkerTestHandler(&fakeWorkerStore{err: e.err}, testExecConfig(), nil)
			rec, body := doWorker(t, h, ep.method, ep.path, auth, ep.body)
			if rec.Code != e.status || body.Error.Code != e.code || body.Error.RequestID == "" {
				t.Fatalf("%s %s with %v = %d %q, want %d %q", ep.method, ep.path, e.err, rec.Code, body.Error.Code, e.status, e.code)
			}
		}
	}
}

func TestWorkerAcks(t *testing.T) {
	task := mustUUID(t).String()
	tok := mustUUID(t).String()
	auth := "Bearer " + testWorkerToken
	next := time.Date(2026, 12, 13, 7, 0, 0, 0, time.FixedZone("x", 3600))
	store := &fakeWorkerStore{ack: domain.AckOutcome{Status: domain.TaskStateRetryWait, Attempt: 2, NextRunAt: &next, Replayed: true}}
	h := newWorkerTestHandler(store, testExecConfig(), nil)

	rec, _ := doWorker(t, h, "POST", "/v1/tasks/"+task+"/fail", auth, `{"lease_token":"`+tok+`","retryable":true,"error_code":"timeout","error_message":"slow"}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":"retry_wait"`) || !strings.Contains(rec.Body.String(), `"next_run_at":"2026-12-13T06:00:00Z"`) || !strings.Contains(rec.Body.String(), `"replayed":true`) {
		t.Fatalf("fail ack = %d %s", rec.Code, rec.Body.String())
	}
	if !store.lastFail.Retryable || store.lastFail.ErrorCode != "timeout" || store.lastFail.ErrorMessage != "slow" || store.lastFail.Backoff == nil {
		t.Fatalf("fail params = %+v", store.lastFail)
	}
	if d := store.lastFail.Backoff(1); d < 0 || d > time.Second {
		t.Fatalf("backoff(1) = %v, want within [0, base]", d)
	}
	store.ack = domain.AckOutcome{Status: domain.TaskStateSucceeded, Attempt: 1}
	rec, _ = doWorker(t, h, "POST", "/v1/tasks/"+task+"/complete", auth, `{"lease_token":"`+tok+`","result":null}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"next_run_at":null`) || store.lastRes != nil || !store.resultSet {
		t.Fatalf("complete null result = %d %s, stored %q", rec.Code, rec.Body.String(), store.lastRes)
	}
	rec, _ = doWorker(t, h, "POST", "/v1/tasks/"+task+"/complete", auth, `{"lease_token":"`+tok+`","result":{"n":1}}`)
	if rec.Code != 200 || string(store.lastRes) != `{"n":1}` {
		t.Fatalf("complete result = %d, stored %q", rec.Code, store.lastRes)
	}
	rec, _ = doWorker(t, h, "POST", "/v1/tasks/"+task+"/heartbeat", auth, `{"lease_token":"`+tok+`"}`)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"lease_expires_at":"2026-12-13T06:00:00Z"`) {
		t.Fatalf("heartbeat = %d %s", rec.Code, rec.Body.String())
	}
}

// PHASE_04.md §10: logs never carry the worker token, lease tokens, payloads,
// results or error messages.
func TestWorkerLogsNeverCarrySecretsOrPayloads(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	task, job, tok := mustUUID(t), mustUUID(t), mustUUID(t)
	store := &fakeWorkerStore{
		claimed:  []domain.ClaimedTask{{TaskID: task, JobID: job, TaskType: "synthetic", Payload: []byte(`{"p":"PAYLOAD-SENTINEL"}`), Attempt: 1, MaxAttempts: 3, LeaseToken: tok, LeaseExpiresAt: time.Now()}},
		ack:      domain.AckOutcome{Status: domain.TaskStateSucceeded, Attempt: 1},
		attempts: []domain.TaskAttempt{{Attempt: 1, WorkerID: "w", Outcome: domain.AttemptOutcomeRetryableFailure, ErrorCode: "x", ErrorMessage: "MESSAGE-SENTINEL"}},
	}
	h := newWorkerTestHandler(store, testExecConfig(), log)
	auth := "Bearer " + testWorkerToken
	ts := task.String()
	doWorker(t, h, "POST", "/v1/workers/claim", auth, `{"worker_id":"w","task_types":["synthetic"],"max_tasks":1}`)
	doWorker(t, h, "POST", "/v1/tasks/"+ts+"/heartbeat", auth, `{"lease_token":"`+tok.String()+`"}`)
	doWorker(t, h, "POST", "/v1/tasks/"+ts+"/complete", auth, `{"lease_token":"`+tok.String()+`","result":{"r":"RESULT-SENTINEL"}}`)
	doWorker(t, h, "POST", "/v1/tasks/"+ts+"/fail", auth, `{"lease_token":"`+tok.String()+`","retryable":false,"error_code":"x","error_message":"MESSAGE-SENTINEL"}`)
	doWorker(t, h, "GET", "/v1/tasks/"+ts+"/attempts", auth, "")
	doWorker(t, h, "POST", "/v1/workers/claim", "Bearer "+testWorkerToken+"-WRONG", `{}`)
	store.err = postgres.ErrLeaseLost
	doWorker(t, h, "POST", "/v1/tasks/"+ts+"/complete", auth, `{"lease_token":"`+tok.String()+`","result":{"r":"RESULT-SENTINEL"}}`)

	out := buf.String()
	if strings.Count(out, "http worker api request") != 7 {
		t.Fatalf("expected 7 log lines, got:\n%s", out)
	}
	for _, secret := range []string{"WORKER-TOKEN-SENTINEL", tok.String(), "PAYLOAD-SENTINEL", "RESULT-SENTINEL", "MESSAGE-SENTINEL"} {
		if strings.Contains(out, secret) {
			t.Fatalf("log contains %q:\n%s", secret, out)
		}
	}
}

func TestWorkerRetriedAckReplaysWhateverBody(t *testing.T) {
	task := mustUUID(t).String()
	tok := mustUUID(t).String()
	auth := "Bearer " + testWorkerToken
	exec := testExecConfig()
	big := `"` + strings.Repeat("r", exec.MaxTaskResultBytes) + `"`
	bodies := []struct{ path, body string }{
		{"/complete", `{"lease_token":"` + tok + `","result":` + big + `}`},
		{"/fail", `{"lease_token":"` + tok + `","retryable":false,"error_code":"Bad Code"}`},
	}
	for _, b := range bodies {
		store := &fakeWorkerStore{replay: true, ack: domain.AckOutcome{Status: domain.TaskStateSucceeded, Attempt: 1, Replayed: true}}
		h := newWorkerTestHandler(store, exec, nil)
		rec, _ := doWorker(t, h, "POST", "/v1/tasks/"+task+b.path, auth, b.body)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"replayed":true`) {
			t.Fatalf("%s retried ack = %d %s, want 200 replayed", b.path, rec.Code, rec.Body.String())
		}
	}
	store := &fakeWorkerStore{}
	h := newWorkerTestHandler(store, exec, nil)
	doWorker(t, h, "POST", "/v1/tasks/"+task+"/complete", auth, `{"lease_token":"`+tok+`","result":{}}`)
	if store.lastMaxResult != exec.MaxTaskResultBytes {
		t.Fatalf("store result limit = %d, want configured %d", store.lastMaxResult, exec.MaxTaskResultBytes)
	}
}

func TestWorkerRequestIDNeverEchoesToken(t *testing.T) {
	var logs bytes.Buffer
	h := newWorkerTestHandler(&fakeWorkerStore{}, testExecConfig(), slog.New(slog.NewJSONHandler(&logs, nil)))
	req := httptest.NewRequest("POST", "/v1/workers/claim", strings.NewReader(`{"worker_id":"w","task_types":["a"],"max_tasks":1}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testWorkerToken)
	req.Header.Set("X-Request-Id", testWorkerToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("claim = %d %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Header().Get("X-Request-Id"), testWorkerToken) || strings.Contains(rec.Body.String(), testWorkerToken) || strings.Contains(logs.String(), testWorkerToken) {
		t.Fatalf("worker token echoed via X-Request-Id")
	}
}
