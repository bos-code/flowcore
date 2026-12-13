//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/api"
	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

const itWorkerToken = "integration-worker-token-0123456789abcdef"

type workerClient struct {
	t      *testing.T
	client *http.Client
	base   string
}

func (c workerClient) do(method, path, token string, body any) (int, map[string]any) {
	c.t.Helper()
	var r io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.base+path, r)
	if err != nil {
		c.t.Fatal(err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		c.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func errCode(m map[string]any) string {
	if e, ok := m["error"].(map[string]any); ok {
		s, _ := e["code"].(string)
		return s
	}
	return ""
}

// Phase 04 P3: the worker HTTP API over the real store, end to end.
func TestPhase04_HTTPWorkerLifecycle(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)
	cfg := newTestConfig(dsn)
	cfg.QueryTimeout = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()

	exec := config.DefaultExecutionConfig()
	exec.WorkerToken = itWorkerToken
	exec.BackoffBase, exec.BackoffCap = 10*time.Millisecond, 10*time.Millisecond
	var logs syncLogBuffer
	srv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store, Jobs: store, Workers: store, Execution: exec,
		Limits: config.DefaultLimitsConfig(), Logger: slog.New(slog.NewJSONHandler(&logs, nil)),
	}))
	defer srv.Close()
	c := workerClient{t: t, client: &http.Client{Timeout: 15 * time.Second}, base: srv.URL}

	code, _, raw := doJSONRequest(t, c.client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", buildJSONBatchPayload("p04-http", 2, false, 0))
	if code != http.StatusCreated {
		t.Fatalf("submit = %d %s", code, raw)
	}
	var job struct {
		JobID string `json:"job_id"`
	}
	_ = json.Unmarshal(raw, &job)
	taskType := "synthetic"

	claimBody := map[string]any{"worker_id": "it-worker", "task_types": []string{taskType}, "max_tasks": 2}
	if code, _ := c.do("POST", "/v1/workers/claim", "", claimBody); code != http.StatusUnauthorized {
		t.Fatalf("claim without token = %d, want 401", code)
	}
	code, claim := c.do("POST", "/v1/workers/claim", itWorkerToken, claimBody)
	tasks, _ := claim["tasks"].([]any)
	if code != 200 || len(tasks) != 2 {
		t.Fatalf("claim = %d %v", code, claim)
	}
	t0, t1 := tasks[0].(map[string]any), tasks[1].(map[string]any)
	id0, tok0 := t0["task_id"].(string), t0["lease_token"].(string)
	id1, tok1 := t1["task_id"].(string), t1["lease_token"].(string)

	if code, m := c.do("POST", "/v1/tasks/"+id0+"/heartbeat", itWorkerToken, map[string]any{"lease_token": tok0}); code != 200 || m["lease_expires_at"] == nil {
		t.Fatalf("heartbeat = %d %v", code, m)
	}
	if code, m := c.do("POST", "/v1/tasks/"+id0+"/heartbeat", itWorkerToken, map[string]any{"lease_token": tok1}); code != 409 || errCode(m) != "lease_lost" {
		t.Fatalf("heartbeat with other task's token = %d %v", code, m)
	}
	if code, m := c.do("POST", "/v1/tasks/"+id0+"/complete", itWorkerToken, map[string]any{"lease_token": tok0, "result": map[string]any{"ok": true}}); code != 200 || m["status"] != "succeeded" || m["replayed"] != false {
		t.Fatalf("complete = %d %v", code, m)
	}
	if code, m := c.do("POST", "/v1/tasks/"+id0+"/complete", itWorkerToken, map[string]any{"lease_token": tok0}); code != 200 || m["replayed"] != true {
		t.Fatalf("replayed complete = %d %v", code, m)
	}
	if code, m := c.do("POST", "/v1/tasks/"+id0+"/fail", itWorkerToken, map[string]any{"lease_token": tok0, "retryable": false, "error_code": "x"}); code != 409 || errCode(m) != "attempt_already_finished" {
		t.Fatalf("fail after complete = %d %v", code, m)
	}
	code, m := c.do("POST", "/v1/tasks/"+id1+"/fail", itWorkerToken, map[string]any{"lease_token": tok1, "retryable": true, "error_code": "upstream_timeout", "error_message": "slow"})
	if code != 200 || m["status"] != "retry_wait" || m["next_run_at"] == nil {
		t.Fatalf("retryable fail = %d %v", code, m)
	}
	time.Sleep(50 * time.Millisecond)
	code, claim = c.do("POST", "/v1/workers/claim", itWorkerToken, claimBody)
	tasks, _ = claim["tasks"].([]any)
	if code != 200 || len(tasks) != 1 || tasks[0].(map[string]any)["attempt"] != float64(2) {
		t.Fatalf("re-claim = %d %v", code, claim)
	}
	if code, m := c.do("POST", "/v1/tasks/"+id1+"/complete", itWorkerToken, map[string]any{"lease_token": tok1}); code != 409 || errCode(m) != "attempt_already_finished" {
		t.Fatalf("stale token complete = %d %v", code, m)
	}
	if code, _ := c.do("GET", "/v1/tasks/"+id1+"/attempts", "", nil); code != 401 {
		t.Fatalf("attempts without token = %d, want 401", code)
	}
	code, m = c.do("GET", "/v1/tasks/"+id1+"/attempts", itWorkerToken, nil)
	atts, _ := m["attempts"].([]any)
	if code != 200 || len(atts) != 2 || atts[0].(map[string]any)["error_message"] != "slow" {
		t.Fatalf("attempts = %d %v", code, m)
	}
	if code, m := c.do("GET", "/v1/tasks/00000000-0000-4000-8000-000000000000/attempts", itWorkerToken, nil); code != 404 || errCode(m) != "task_not_found" {
		t.Fatalf("unknown task attempts = %d %v", code, m)
	}

	code, _, raw = doJSONRequest(t, c.client, http.MethodGet, srv.URL+"/v1/jobs/"+job.JobID, "", nil)
	if code != 200 || !strings.Contains(string(raw), `"succeeded_tasks":1`) || !strings.Contains(string(raw), `"running_tasks":1`) {
		t.Fatalf("job progress = %d %s", code, raw)
	}
	for _, secret := range []string{itWorkerToken, tok0, tok1, `"slow"`} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("logs contain %q", secret)
		}
	}
}
