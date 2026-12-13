package flowcore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testToken = "sdk-test-token-0123456789abcdef"

type ackCall struct {
	TaskID       string
	Path         string
	LeaseToken   string          `json:"lease_token"`
	Result       json.RawMessage `json:"result"`
	Retryable    *bool           `json:"retryable"`
	ErrorCode    string          `json:"error_code"`
	ErrorMessage string          `json:"error_message"`
}

// fakeServer serves the worker API from a queue of tasks.
type fakeServer struct {
	t           *testing.T
	mu          sync.Mutex
	queue       []ClaimedTask
	claims      []int // max_tasks per claim
	acks        []ackCall
	heartbeats  int
	leaseMs     int64
	hbMs        int64
	hbStatus    func(n int) (int, string) // status and code for the nth heartbeat
	ackStatus   func(n int, c ackCall) (int, string, bool)
	claimStatus int
	issued      map[string]string // task ID -> lease token handed out by claim
	skew        time.Duration     // added to every lease_expires_at, as a server clock offset would be
	srv         *httptest.Server
}

// taskRoute matches exactly POST /v1/tasks/{id}/{action}, as the real API does.
func taskRoute(r *http.Request) (id, action string, ok bool) {
	parts := strings.Split(r.URL.Path, "/")
	if r.Method != http.MethodPost || len(parts) != 5 || parts[0] != "" || parts[1] != "v1" || parts[2] != "tasks" || parts[3] == "" {
		return "", "", false
	}
	return parts[3], parts[4], true
}

func newFake(t *testing.T, tasks ...ClaimedTask) *fakeServer {
	f := &fakeServer{t: t, queue: tasks, leaseMs: 30000, hbMs: 10000, issued: map[string]string{}}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func writeErr(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]string{"code": code, "message": code}})
}

func (f *fakeServer) serve(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+testToken {
		writeErr(w, 401, CodeUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id, action, isTask := taskRoute(r)
	if isTask && f.issued[id] == "" {
		writeErr(w, 404, "task_not_found")
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/workers/claim":
		if f.claimStatus != 0 {
			writeErr(w, f.claimStatus, "boom")
			return
		}
		var req struct {
			MaxTasks int `json:"max_tasks"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		f.claims = append(f.claims, req.MaxTasks)
		n := min(req.MaxTasks, len(f.queue))
		out := f.queue[:n]
		f.queue = f.queue[n:]
		for i := range out {
			f.issued[out[i].TaskID] = out[i].LeaseToken
			out[i].LeaseExpiresAt = time.Now().Add(time.Duration(f.leaseMs)*time.Millisecond + f.skew)
		}
		_ = json.NewEncoder(w).Encode(ClaimResponse{LeaseDurationMs: f.leaseMs, HeartbeatIntervalMs: f.hbMs, Tasks: append([]ClaimedTask{}, out...)})
	case isTask && action == "heartbeat":
		var hb struct {
			LeaseToken string `json:"lease_token"`
		}
		_ = json.NewDecoder(r.Body).Decode(&hb)
		if hb.LeaseToken != f.issued[id] {
			writeErr(w, 409, CodeLeaseLost)
			return
		}
		f.heartbeats++
		if f.hbStatus != nil {
			if st, code := f.hbStatus(f.heartbeats); st != 200 {
				writeErr(w, st, code)
				return
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"lease_expires_at": time.Now().Add(time.Minute + f.skew)})
	case isTask && (action == "complete" || action == "fail"):
		var c ackCall
		_ = json.NewDecoder(r.Body).Decode(&c)
		c.TaskID, c.Path = id, action
		f.acks = append(f.acks, c)
		replayed := false
		if f.ackStatus != nil {
			st, code, rep := f.ackStatus(len(f.acks), c)
			if st != 200 {
				writeErr(w, st, code)
				return
			}
			replayed = rep
		}
		status := "succeeded"
		if c.Path == "fail" {
			status = "failed"
			if c.Retryable != nil && *c.Retryable {
				status = "retry_wait"
			}
		}
		_ = json.NewEncoder(w).Encode(AckResponse{Status: status, Attempt: 1, Replayed: replayed})
	default:
		writeErr(w, 404, "not_found")
	}
}

func (f *fakeServer) snapshot() ([]ackCall, []int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ackCall{}, f.acks...), append([]int{}, f.claims...), f.heartbeats
}

func task(id, typ string) ClaimedTask {
	return ClaimedTask{TaskID: id, JobID: "job-1", TaskType: typ, Payload: json.RawMessage(`{}`), Attempt: 1, MaxAttempts: 3, LeaseToken: "lease-" + id}
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func newTestWorker(t *testing.T, f *fakeServer, mod func(*WorkerConfig)) (*Worker, *syncBuf) {
	t.Helper()
	logs := &syncBuf{}
	cfg := WorkerConfig{BaseURL: f.srv.URL, Token: testToken, WorkerID: "w-test", PollMin: 5 * time.Millisecond, PollMax: 20 * time.Millisecond,
		Logger: slog.New(slog.NewJSONHandler(logs, nil))}
	if mod != nil {
		mod(&cfg)
	}
	w, err := NewWorker(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return w, logs
}

// runUntil runs w until cond holds (or 5s pass), then stops it and waits.
func runUntil(t *testing.T, w *Worker, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			<-errCh
			t.Fatal("condition not reached in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return")
	}
}

func acksN(f *fakeServer, n int) func() bool {
	return func() bool { a, _, _ := f.snapshot(); return len(a) >= n }
}

func TestWorkerCompletesFailsAndRecoversPanics(t *testing.T) {
	f := newFake(t, task("ok", "t"), task("retry", "t"), task("perm", "t"), task("panic", "t"), task("badjson", "t"))
	w, logs := newTestWorker(t, f, func(c *WorkerConfig) { c.Concurrency = 5 })
	w.Handle("t", func(ctx context.Context, tk Task) (json.RawMessage, error) {
		switch tk.ID {
		case "retry":
			return nil, errors.New("upstream\ntimeout")
		case "perm":
			return nil, Permanent(errors.New("bad input"))
		case "panic":
			panic("kaboom")
		case "badjson":
			return json.RawMessage(`{`), nil
		}
		return json.RawMessage(`{"n":1}`), nil
	})
	runUntil(t, w, acksN(f, 5))

	acks, _, _ := f.snapshot()
	got := map[string]ackCall{}
	for _, a := range acks {
		got[a.TaskID] = a
		if a.LeaseToken != "lease-"+a.TaskID {
			t.Fatalf("ack for %s used token %q", a.TaskID, a.LeaseToken)
		}
	}
	if a := got["ok"]; a.Path != "complete" || string(a.Result) != `{"n":1}` {
		t.Fatalf("ok ack = %+v", a)
	}
	check := func(id string, retryable bool, code string) {
		a := got[id]
		if a.Path != "fail" || a.Retryable == nil || *a.Retryable != retryable || a.ErrorCode != code {
			t.Fatalf("%s ack = %+v, want fail retryable=%v code=%s", id, a, retryable, code)
		}
	}
	check("retry", true, ErrorCodeHandlerError)
	check("perm", false, ErrorCodeHandlerError)
	check("panic", true, ErrorCodeHandlerPanic)
	check("badjson", false, ErrorCodeInvalidResult)
	if got["retry"].ErrorMessage != "upstream timeout" {
		t.Fatalf("message not cleaned: %q", got["retry"].ErrorMessage)
	}
	if strings.Contains(logs.String(), testToken) || strings.Contains(logs.String(), "lease-ok") {
		t.Fatal("log contains the worker token or a lease token")
	}
	for _, want := range []string{`"task_id":"ok"`, `"job_id":"job-1"`, `"attempt":1`, `"worker_id":"w-test"`, `"outcome":"succeeded"`, `"duration_ms"`} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("log missing %s: %s", want, logs.String())
		}
	}
}

func TestWorkerLeaseLostCancelsHandlerWithoutAck(t *testing.T) {
	f := newFake(t, task("a", "t"))
	f.hbMs = 10
	f.hbStatus = func(n int) (int, string) {
		if n >= 2 {
			return 409, CodeLeaseLost
		}
		return 200, ""
	}
	w, _ := newTestWorker(t, f, nil)
	cancelled := make(chan struct{})
	w.Handle("t", func(ctx context.Context, tk Task) (json.RawMessage, error) {
		<-ctx.Done()
		close(cancelled)
		return nil, ctx.Err()
	})
	runUntil(t, w, func() bool {
		select {
		case <-cancelled:
			return true
		default:
			return false
		}
	})
	time.Sleep(50 * time.Millisecond)
	if acks, _, _ := f.snapshot(); len(acks) != 0 {
		t.Fatalf("acked after lease_lost: %+v", acks)
	}
}

func TestWorkerRetriesAckAndAcceptsReplay(t *testing.T) {
	f := newFake(t, task("a", "t"))
	f.ackStatus = func(n int, c ackCall) (int, string, bool) {
		if n == 1 {
			return 503, "database_unavailable", false
		}
		return 200, "", true
	}
	w, logs := newTestWorker(t, f, nil)
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
	runUntil(t, w, acksN(f, 2))
	acks, _, _ := f.snapshot()
	if len(acks) != 2 || acks[0].Path != "complete" || acks[1].Path != "complete" {
		t.Fatalf("acks = %+v, want two completes", acks)
	}
	time.Sleep(20 * time.Millisecond)
	if !strings.Contains(logs.String(), `"outcome":"succeeded_replayed"`) {
		t.Fatalf("replay outcome not logged: %s", logs.String())
	}
}

func TestWorkerAckStopsOnLeaseLostAndClientErrors(t *testing.T) {
	f := newFake(t, task("lost", "t"), task("bad", "t"))
	f.ackStatus = func(n int, c ackCall) (int, string, bool) {
		if c.TaskID == "lost" {
			return 409, CodeLeaseLost, false
		}
		return 400, "validation_error", false
	}
	w, _ := newTestWorker(t, f, func(c *WorkerConfig) { c.Concurrency = 2 })
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
	runUntil(t, w, acksN(f, 2))
	time.Sleep(100 * time.Millisecond)
	if acks, _, _ := f.snapshot(); len(acks) != 2 {
		t.Fatalf("acks = %d, want 2 (no retry on 409 or 400)", len(acks))
	}
}

func TestWorkerConvertsResultTooLargeToPermanentFail(t *testing.T) {
	f := newFake(t, task("big", "t"))
	f.ackStatus = func(n int, c ackCall) (int, string, bool) {
		if c.Path == "complete" {
			return 400, CodeResultTooLarge, false
		}
		return 200, "", false
	}
	w, _ := newTestWorker(t, f, nil)
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return json.RawMessage(`{"big":true}`), nil })
	runUntil(t, w, acksN(f, 2))
	acks, _, _ := f.snapshot()
	if a := acks[1]; a.Path != "fail" || a.Retryable == nil || *a.Retryable || a.ErrorCode != ErrorCodeResultTooLarge {
		t.Fatalf("second ack = %+v, want permanent fail result_too_large", a)
	}
}

func TestWorkerGracefulDrainFinishesInFlight(t *testing.T) {
	f := newFake(t, task("slow", "t"))
	w, _ := newTestWorker(t, f, func(c *WorkerConfig) { c.DrainTimeout = 5 * time.Second })
	started := make(chan struct{})
	w.Handle("t", func(ctx context.Context, tk Task) (json.RawMessage, error) {
		close(started)
		time.Sleep(200 * time.Millisecond)
		return nil, ctx.Err() // nil unless cancelled
	})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()
	<-started
	cancel()
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	acks, claims, _ := f.snapshot()
	if len(acks) != 1 || acks[0].Path != "complete" {
		t.Fatalf("acks = %+v, want one complete after drain", acks)
	}
	n := len(claims)
	time.Sleep(50 * time.Millisecond)
	if _, c2, _ := f.snapshot(); len(c2) != n {
		t.Fatal("claimed after shutdown")
	}
}

func TestWorkerDrainTimeoutReportsShutdown(t *testing.T) {
	f := newFake(t, task("hang", "t"))
	w, _ := newTestWorker(t, f, func(c *WorkerConfig) { c.DrainTimeout = 100 * time.Millisecond })
	started := make(chan struct{})
	w.Handle("t", func(ctx context.Context, tk Task) (json.RawMessage, error) {
		close(started)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()
	<-started
	cancel()
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	acks, _, _ := f.snapshot()
	if len(acks) != 1 || acks[0].Path != "fail" || acks[0].Retryable == nil || !*acks[0].Retryable || acks[0].ErrorCode != ErrorCodeWorkerShutdown {
		t.Fatalf("acks = %+v, want retryable worker_shutdown", acks)
	}
}

func TestWorkerNeverClaimsMoreThanFreeSlots(t *testing.T) {
	var tasks []ClaimedTask
	for i := range 12 {
		tasks = append(tasks, task(string(rune('a'+i)), "t"))
	}
	f := newFake(t, tasks...)
	w, _ := newTestWorker(t, f, func(c *WorkerConfig) { c.Concurrency = 3 })
	var running, peak atomic.Int64
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		running.Add(-1)
		return nil, nil
	})
	runUntil(t, w, acksN(f, 12))
	_, claims, _ := f.snapshot()
	for _, c := range claims {
		if c < 1 || c > 3 {
			t.Fatalf("claim asked for %d tasks with concurrency 3", c)
		}
	}
	if peak.Load() > 3 {
		t.Fatalf("peak concurrency %d > 3", peak.Load())
	}
}

func TestWorkerHeartbeatsLongTasks(t *testing.T) {
	f := newFake(t, task("long", "t"))
	f.hbMs = 10
	w, _ := newTestWorker(t, f, nil)
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) {
		time.Sleep(80 * time.Millisecond)
		return nil, nil
	})
	runUntil(t, w, acksN(f, 1))
	if _, _, hb := f.snapshot(); hb < 3 {
		t.Fatalf("heartbeats = %d, want several during an 80ms task at 10ms", hb)
	}
}

func TestWorkerStopsOnUnauthorized(t *testing.T) {
	f := newFake(t)
	w, err := NewWorker(WorkerConfig{BaseURL: f.srv.URL, Token: "wrong-token"})
	if err != nil {
		t.Fatal(err)
	}
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := w.Run(ctx); !IsCode(err, CodeUnauthorized) {
		t.Fatalf("Run = %v, want unauthorized", err)
	}
}

func TestWorkerBacksOffOnClaimErrors(t *testing.T) {
	f := newFake(t)
	f.claimStatus = 503
	w, _ := newTestWorker(t, f, nil)
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run = %v, want nil after transient claim errors", err)
	}
}

func TestNewWorkerAndHandleValidation(t *testing.T) {
	if _, err := NewWorker(WorkerConfig{BaseURL: "ftp://x", Token: "t"}); err == nil {
		t.Fatal("bad scheme accepted")
	}
	if _, err := NewWorker(WorkerConfig{BaseURL: "http://x", Token: ""}); err == nil {
		t.Fatal("empty token accepted")
	}
	if _, err := NewWorker(WorkerConfig{BaseURL: "http://x", Token: "same", WorkerID: "same"}); err == nil {
		t.Fatal("worker ID equal to token accepted")
	}
	w, err := NewWorker(WorkerConfig{BaseURL: "http://x", Token: "t"})
	if err != nil || w.ID() == "" {
		t.Fatalf("default worker: %v %q", err, w.ID())
	}
	if err := w.Run(context.Background()); err == nil {
		t.Fatal("Run with no handlers succeeded")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("Handle after Run did not panic")
		}
	}()
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
}

func TestCleanMessage(t *testing.T) {
	long := strings.Repeat("é", 600) // 1200 bytes
	got := cleanMessage("a\x00b\tc\xff " + long)
	if len(got) > maxErrorMessageBytes || !strings.HasPrefix(got, "a b c?") {
		t.Fatalf("cleanMessage = %q (%d bytes)", got[:10], len(got))
	}
	if !strings.HasSuffix(got, "é") {
		t.Fatal("cut inside a rune")
	}
	if !IsPermanent(Permanent(errors.New("x"))) || IsPermanent(errors.New("x")) || Permanent(nil) != nil {
		t.Fatal("Permanent/IsPermanent")
	}
}
