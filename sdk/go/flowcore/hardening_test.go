package flowcore

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestNewClientRejectsQueryFragmentAndUserInfo(t *testing.T) {
	for _, u := range []string{"http://x/?a=1", "http://x/#f", "http://u:p@x", "http://x?"} {
		if _, err := NewClient(u, "t", nil); err == nil {
			t.Errorf("NewClient(%q) accepted", u)
		}
	}
	if _, err := NewClient("https://x/base/", "t", nil); err != nil {
		t.Fatalf("path base rejected: %v", err)
	}
}

func TestClientDoesNotFollowRedirects(t *testing.T) {
	var leaked atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			leaked.Store(true)
		}
	}))
	defer target.Close()
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer src.Close()
	// The caller's client is not changed.
	hc := &http.Client{}
	c, err := NewClient(src.URL, testToken, hc)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Claim(context.Background(), "w", []string{"t"}, 1)
	var ae *APIError
	if !errors.As(err, &ae) || ae.StatusCode != http.StatusTemporaryRedirect || retryable(err) {
		t.Fatalf("Claim = %v, want non-retryable 307", err)
	}
	if leaked.Load() {
		t.Fatal("token sent to the redirect target")
	}
	if hc.CheckRedirect != nil {
		t.Fatal("caller's http.Client was modified")
	}
}

func TestClientRejectsOversizedResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"tasks":[` + strings.Repeat(" ", 200) + `]}`))
	}))
	defer srv.Close()
	c, _ := NewClient(srv.URL, testToken, nil)
	var out ClaimResponse
	if err := c.doLimit(context.Background(), http.MethodPost, "/v1/workers/claim", nil, &out, 100); err == nil || !strings.Contains(err.Error(), "exceeds 100 bytes") {
		t.Fatalf("doLimit = %v, want size error", err)
	}
	if got := claimResponseLimit(32); got < 32*6*(64<<10) {
		t.Fatalf("claim limit %d too small for 32 max-size payloads", got)
	}
}

func TestNewWorkerRejectsIDContainingToken(t *testing.T) {
	if _, err := NewWorker(WorkerConfig{BaseURL: "http://x", Token: "secret-token-value", WorkerID: "host-secret-token-value-1"}); err == nil {
		t.Fatal("worker ID containing the token accepted")
	}
}

func TestHandleRejectsSpacedTaskType(t *testing.T) {
	w, err := NewWorker(WorkerConfig{BaseURL: "http://x", Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("Handle accepted a task type with a trailing space")
		}
	}()
	w.Handle("synthetic.noop ", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
}

func TestRunRejectsTooManyTaskTypes(t *testing.T) {
	w, _ := NewWorker(WorkerConfig{BaseURL: "http://x", Token: "t"})
	for i := range maxClaimTaskTypes + 1 {
		w.Handle(string(rune('a'+i%26))+strings.Repeat("x", i), func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
	}
	if err := w.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "task types") {
		t.Fatalf("Run = %v, want too many task types", err)
	}
}

func TestWorkerStopsOnRejectedClaim(t *testing.T) {
	f := newFake(t)
	f.claimStatus = http.StatusBadRequest
	w, _ := newTestWorker(t, f, nil)
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) { return nil, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var ae *APIError
	if err := w.Run(ctx); !errors.As(err, &ae) || ae.StatusCode != http.StatusBadRequest {
		t.Fatalf("Run = %v, want the 400 claim error", err)
	}
}

func TestWorkerRetriesHeartbeatSoonAfterTransientFailure(t *testing.T) {
	f := newFake(t, task("long", "t"))
	f.hbMs = 200
	f.hbStatus = func(n int) (int, string) {
		if n == 1 {
			return 503, "unavailable"
		}
		return 200, ""
	}
	var second atomic.Int64
	w, _ := newTestWorker(t, f, nil)
	start := time.Now()
	w.Handle("t", func(ctx context.Context, _ Task) (json.RawMessage, error) {
		for {
			if _, _, hb := f.snapshot(); hb >= 2 {
				second.Store(int64(time.Since(start)))
				return nil, nil
			}
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(2 * time.Millisecond):
			}
		}
	})
	runUntil(t, w, acksN(f, 1))
	// First heartbeat at ~200ms fails; the retry comes after ~50ms, well
	// before the next full interval at ~400ms.
	if d := time.Duration(second.Load()); d >= 350*time.Millisecond {
		t.Fatalf("second heartbeat after %v, want a quick retry", d)
	}
}

func TestForcedShutdownStopsHeartbeatsForStuckHandler(t *testing.T) {
	old := handlerStopWait
	handlerStopWait = 50 * time.Millisecond
	t.Cleanup(func() { handlerStopWait = old })
	f := newFake(t, task("stuck", "t"))
	f.hbMs = 10
	w, _ := newTestWorker(t, f, func(c *WorkerConfig) { c.DrainTimeout = 30 * time.Millisecond })
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	started := make(chan struct{})
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) {
		close(started)
		<-release // ignores its context
		return nil, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()
	<-started
	cancel()
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	_, _, before := f.snapshot()
	time.Sleep(100 * time.Millisecond)
	if _, _, after := f.snapshot(); after != before {
		t.Fatalf("heartbeats went on after Run returned: %d -> %d", before, after)
	}
}

func TestFailAckRetriesWithShortMessageOnValidationError(t *testing.T) {
	f := newFake(t, task("x", "t"))
	f.ackStatus = func(n int, c ackCall) (int, string, bool) {
		if len(c.ErrorMessage) > minServerErrorMessageBytes {
			return 400, codeValidationError, false
		}
		return 200, "", false
	}
	w, _ := newTestWorker(t, f, nil)
	w.Handle("t", func(context.Context, Task) (json.RawMessage, error) {
		return nil, errors.New(strings.Repeat("e", 500))
	})
	runUntil(t, w, acksN(f, 2))
	acks, _, _ := f.snapshot()
	if len(acks) != 2 || len(acks[1].ErrorMessage) != minServerErrorMessageBytes || acks[1].ErrorCode != ErrorCodeHandlerError {
		t.Fatalf("acks = %+v, want a retry with a %d-byte message", acks, minServerErrorMessageBytes)
	}
}

// F9: the worker paces heartbeats from the durations in the claim response,
// never from the server's lease_expires_at timestamps, so a large clock offset
// between worker and server changes nothing.
func TestWorkerIgnoresServerClockSkew(t *testing.T) {
	for _, skew := range []time.Duration{-time.Hour, time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			f := newFake(t, task("skewed", "t"))
			f.hbMs, f.skew = 10, skew
			w, _ := newTestWorker(t, f, nil)
			w.Handle("t", func(context.Context, Task) (json.RawMessage, error) {
				time.Sleep(80 * time.Millisecond)
				return json.RawMessage(`{"ok":true}`), nil
			})
			runUntil(t, w, acksN(f, 1))
			acks, _, hb := f.snapshot()
			if hb < 3 {
				t.Fatalf("heartbeats = %d, want several during an 80ms task at 10ms", hb)
			}
			if len(acks) != 1 || acks[0].Path != "complete" {
				t.Fatalf("acks = %+v, want one complete", acks)
			}
		})
	}
}
