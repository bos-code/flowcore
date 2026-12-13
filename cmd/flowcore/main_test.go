package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/store/postgres"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func reserveLoopbackPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	return addr
}

func assertNoSecrets(t *testing.T, text string, secrets ...string) {
	t.Helper()
	for _, s := range secrets {
		if strings.Contains(text, s) {
			t.Fatalf("output leaked secret %q:\n%s", s, text)
		}
	}
}

func TestRunFailsFastOnInvalidConfigAndRedactsSecrets(t *testing.T) {
	t.Run("missing_database_url", func(t *testing.T) {
		t.Setenv("FLOWCORE_LISTEN_ADDR", reserveLoopbackPort(t))
		t.Setenv("FLOWCORE_DATABASE_URL", "")

		var logs syncLogBuffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		err := run(context.Background(), log, runOptions{})
		if err == nil {
			t.Fatal("expected error when FLOWCORE_DATABASE_URL is empty")
		}
	})

	t.Run("invalid_database_url_redacts_credentials", func(t *testing.T) {
		t.Setenv("FLOWCORE_LISTEN_ADDR", reserveLoopbackPort(t))
		t.Setenv("FLOWCORE_DATABASE_URL", "postgres://secret_user:secret_pass@127.0.0.1:5432/secret_db?sslmode=bogus&token=tok_secret")

		var logs syncLogBuffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		err := run(context.Background(), log, runOptions{})
		if err == nil {
			t.Fatal("expected error for invalid sslmode")
		}
		assertNoSecrets(t, err.Error()+"\n"+logs.String(), "secret_user", "secret_pass", "secret_db", "tok_secret")
	})

	t.Run("non_loopback_listen_addr", func(t *testing.T) {
		t.Setenv("FLOWCORE_LISTEN_ADDR", "0.0.0.0:8080")
		t.Setenv("FLOWCORE_DATABASE_URL", "postgres://secret_user:secret_pass@127.0.0.1:5432/flowcore?sslmode=disable")

		var logs syncLogBuffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		err := run(context.Background(), log, runOptions{})
		if err == nil {
			t.Fatal("expected error for non-loopback listen address")
		}
		assertNoSecrets(t, err.Error()+"\n"+logs.String(), "secret_user", "secret_pass")
	})

	t.Run("invalid_worker_token", func(t *testing.T) {
		t.Setenv("FLOWCORE_LISTEN_ADDR", reserveLoopbackPort(t))
		t.Setenv("FLOWCORE_DATABASE_URL", "postgres://secret_user:secret_pass@127.0.0.1:5432/flowcore?sslmode=disable")
		t.Setenv("FLOWCORE_WORKER_TOKEN", "worker_tok_secret_short")

		var logs syncLogBuffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		err := run(context.Background(), log, runOptions{})
		if err == nil || !strings.Contains(err.Error(), "FLOWCORE_WORKER_TOKEN") {
			t.Fatalf("err = %v, want the short FLOWCORE_WORKER_TOKEN rejected", err)
		}
		assertNoSecrets(t, err.Error()+"\n"+logs.String(), "secret_user", "secret_pass", "worker_tok_secret")
	})

	t.Run("invalid_limits_config", func(t *testing.T) {
		t.Setenv("FLOWCORE_LISTEN_ADDR", reserveLoopbackPort(t))
		t.Setenv("FLOWCORE_DATABASE_URL", "postgres://secret_user:secret_pass@127.0.0.1:5432/flowcore?sslmode=disable")
		t.Setenv("FLOWCORE_MAX_TASKS_PER_JOB", "0")

		var logs syncLogBuffer
		log := slog.New(slog.NewJSONHandler(&logs, nil))
		err := run(context.Background(), log, runOptions{})
		if err == nil {
			t.Fatal("expected error for invalid FLOWCORE_MAX_TASKS_PER_JOB")
		}
		assertNoSecrets(t, err.Error()+"\n"+logs.String(), "secret_user", "secret_pass")
	})
}

func TestRunOptionBStartupAndCleanShutdown(t *testing.T) {
	dbAddr := reserveLoopbackPort(t)
	listenAddr := reserveLoopbackPort(t)

	t.Setenv("FLOWCORE_LISTEN_ADDR", listenAddr)
	t.Setenv("FLOWCORE_DATABASE_URL", fmt.Sprintf("postgres://secret_user:secret_pass@%s/flowcore_test?sslmode=disable&token=tok_secret", dbAddr))
	t.Setenv("FLOWCORE_DB_CONNECT_TIMEOUT", "150ms")
	t.Setenv("FLOWCORE_DB_HEALTH_TIMEOUT", "150ms")
	t.Setenv("FLOWCORE_DB_QUERY_TIMEOUT", "1s")
	t.Setenv("FLOWCORE_WORKER_TOKEN", "worker_tok_secret_0123456789abcdef")
	t.Setenv("FLOWCORE_SWEEP_INTERVAL", "100ms")

	var logs syncLogBuffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type listenInfo struct {
		addr  string
		store *postgres.Store
	}
	readyCh := make(chan listenInfo, 1)
	runErrCh := make(chan error, 1)

	go func() {
		runErrCh <- run(ctx, log, runOptions{
			shutdownTimeout: 2 * time.Second,
			onListening: func(addr string, store *postgres.Store) {
				readyCh <- listenInfo{addr: addr, store: store}
			},
		})
	}()

	var info listenInfo
	select {
	case info = <-readyCh:
	case err := <-runErrCh:
		t.Fatalf("run exited early before listening: %v\nlogs:\n%s", err, logs.String())
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for server to listen\nlogs:\n%s", logs.String())
	}

	client := &http.Client{Timeout: 2 * time.Second}

	// /health/live must return 200 alive even when PostgreSQL is unreachable.
	resp, err := client.Get("http://" + info.addr + "/health/live")
	if err != nil {
		t.Fatalf("GET /health/live: %v", err)
	}
	liveBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var liveBody map[string]string
	if err := json.Unmarshal(liveBytes, &liveBody); err != nil {
		t.Fatalf("decode /health/live: %v (%s)", err, liveBytes)
	}
	if resp.StatusCode != http.StatusOK || liveBody["status"] != "alive" {
		t.Fatalf("/health/live = %d %s, want 200 alive", resp.StatusCode, liveBytes)
	}

	// /health/ready must return 503 not_ready when PostgreSQL port is closed.
	resp, err = client.Get("http://" + info.addr + "/health/ready")
	if err != nil {
		t.Fatalf("GET /health/ready: %v", err)
	}
	readyBytes, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	var readyBody map[string]string
	if err := json.Unmarshal(readyBytes, &readyBody); err != nil {
		t.Fatalf("decode /health/ready: %v (%s)", err, readyBytes)
	}
	if resp.StatusCode != http.StatusServiceUnavailable || readyBody["status"] != "not_ready" {
		t.Fatalf("/health/ready = %d %s, want 503 not_ready", resp.StatusCode, readyBytes)
	}

	// Worker endpoints are wired when FLOWCORE_WORKER_TOKEN is set: a request
	// without the token is rejected before any database access.
	resp, err = client.Post("http://"+info.addr+"/v1/workers/claim", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST /v1/workers/claim: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("/v1/workers/claim without token = %d, want 401", resp.StatusCode)
	}
	if readyBody["reason"] != postgres.ReasonDatabaseUnavailable && readyBody["reason"] != postgres.ReasonDatabaseTimeout {
		t.Fatalf("/health/ready reason = %q, want database_unavailable or database_timeout", readyBody["reason"])
	}

	if info.store.IsClosed() {
		t.Fatal("store must remain open while server is running")
	}

	// The lease sweeper runs against the unreachable database, logs the
	// failure by reason only, and keeps the server up.
	sweepDeadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logs.String(), "lease sweep failed") {
		if time.Now().After(sweepDeadline) {
			t.Fatalf("no sweep attempt logged\nlogs:\n%s", logs.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if resp, err := client.Get("http://" + info.addr + "/health/live"); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("server unhealthy after sweep failure: %v", err)
	} else {
		resp.Body.Close()
	}

	// Trigger graceful shutdown.
	cancel()
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("run returned error on graceful shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for graceful shutdown")
	}

	if !info.store.IsClosed() {
		t.Fatal("expected store to be closed after graceful shutdown")
	}

	logText := logs.String()
	assertNoSecrets(t, logText, "secret_user", "secret_pass", "tok_secret", "worker_tok_secret")
	for _, msg := range []string{"database pool configured", "flowcore listening", "lease sweeper started", "shutting down server", "lease sweeper stopped", "server shutdown complete"} {
		if !strings.Contains(logText, msg) {
			t.Fatalf("expected log message %q in:\n%s", msg, logText)
		}
	}
}

func TestRunShutdownGatingAndDrainOrdering(t *testing.T) {
	dbAddr := reserveLoopbackPort(t)
	listenAddr := reserveLoopbackPort(t)

	t.Setenv("FLOWCORE_LISTEN_ADDR", listenAddr)
	t.Setenv("FLOWCORE_DATABASE_URL", fmt.Sprintf("postgres://user:pass@%s/flowcore_test?sslmode=disable", dbAddr))
	t.Setenv("FLOWCORE_DB_CONNECT_TIMEOUT", "100ms")
	t.Setenv("FLOWCORE_DB_HEALTH_TIMEOUT", "100ms")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	inFlightEntered := make(chan struct{})
	releaseInFlight := make(chan struct{})
	readyCh := make(chan struct {
		addr  string
		store *postgres.Store
	}, 1)
	runErrCh := make(chan error, 1)
	var stepsMu sync.Mutex
	var steps []string
	var storeRef *postgres.Store

	go func() {
		runErrCh <- run(ctx, slog.New(slog.NewJSONHandler(io.Discard, nil)), runOptions{
			shutdownTimeout: 2 * time.Second,
			onShutdownStep: func(step string) {
				stepsMu.Lock()
				defer stepsMu.Unlock()
				if step == "sweeper_stopped" && storeRef.IsClosed() {
					step += "(store already closed)"
				}
				steps = append(steps, step)
			},
			wrapHandler: func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/health/ready" {
						close(inFlightEntered)
						<-releaseInFlight
					}
					next.ServeHTTP(w, r)
				})
			},
			onListening: func(addr string, store *postgres.Store) {
				readyCh <- struct {
					addr  string
					store *postgres.Store
				}{addr: addr, store: store}
			},
		})
	}()

	info := <-readyCh
	stepsMu.Lock()
	storeRef = info.store
	stepsMu.Unlock()

	// Start an in-flight /health/ready request and hold it just before handler execution.
	type httpResult struct {
		code int
		body []byte
		err  error
	}
	reqDone := make(chan httpResult, 1)
	go func() {
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Get("http://" + info.addr + "/health/ready")
		if err != nil {
			reqDone <- httpResult{err: err}
			return
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		reqDone <- httpResult{code: resp.StatusCode, body: b}
	}()

	<-inFlightEntered

	// Initiate shutdown while the HTTP request is active.
	cancel()

	// Wait for MarkShuttingDown to take effect before releasing the in-flight request.
	deadline := time.Now().Add(2 * time.Second)
	for !info.store.IsShuttingDown() {
		if time.Now().After(deadline) {
			close(releaseInFlight)
			t.Fatal("timed out waiting for store.MarkShuttingDown()")
		}
		time.Sleep(2 * time.Millisecond)
	}

	// Store MUST NOT be closed while srv.Shutdown is still draining the active request.
	if info.store.IsClosed() {
		close(releaseInFlight)
		t.Fatal("store was closed before in-flight HTTP request drained")
	}

	// Allow the in-flight /health/ready request to proceed during shutdown gating.
	close(releaseInFlight)

	res := <-reqDone
	if res.err != nil {
		t.Fatalf("in-flight /health/ready failed: %v", res.err)
	}
	var body map[string]string
	if err := json.Unmarshal(res.body, &body); err != nil {
		t.Fatalf("decode response: %v (%s)", err, res.body)
	}
	if res.code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonShuttingDown {
		t.Fatalf("during shutdown /health/ready = %d %s, want 503 shutting_down", res.code, res.body)
	}

	// Server should now finish draining and close the store cleanly.
	select {
	case err := <-runErrCh:
		if err != nil {
			t.Fatalf("run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for run to exit after drain")
	}

	if !info.store.IsClosed() {
		t.Fatal("expected store to be closed after server exited")
	}

	// Ordered shutdown: HTTP drains, then the sweeper stops, then the store closes.
	stepsMu.Lock()
	got := strings.Join(steps, ",")
	stepsMu.Unlock()
	if want := "http_stopped,sweeper_stopped,store_closed"; got != want {
		t.Fatalf("shutdown steps = %s, want %s", got, want)
	}
}

func TestRunShutdownTimeoutForcesCloseAndClosesStore(t *testing.T) {
	dbAddr := reserveLoopbackPort(t)
	listenAddr := reserveLoopbackPort(t)

	t.Setenv("FLOWCORE_LISTEN_ADDR", listenAddr)
	t.Setenv("FLOWCORE_DATABASE_URL", fmt.Sprintf("postgres://user:pass@%s/flowcore_test?sslmode=disable", dbAddr))
	t.Setenv("FLOWCORE_DB_CONNECT_TIMEOUT", "100ms")
	t.Setenv("FLOWCORE_DB_HEALTH_TIMEOUT", "100ms")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hungEntered := make(chan struct{})
	releaseHung := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-releaseHung:
		default:
			close(releaseHung)
		}
	})

	readyCh := make(chan struct {
		addr  string
		store *postgres.Store
	}, 1)
	runErrCh := make(chan error, 1)

	go func() {
		runErrCh <- run(ctx, slog.New(slog.NewJSONHandler(io.Discard, nil)), runOptions{
			shutdownTimeout: 40 * time.Millisecond,
			wrapHandler: func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					close(hungEntered)
					<-releaseHung
					next.ServeHTTP(w, r)
				})
			},
			onListening: func(addr string, store *postgres.Store) {
				readyCh <- struct {
					addr  string
					store *postgres.Store
				}{addr: addr, store: store}
			},
		})
	}()

	info := <-readyCh

	go func() {
		client := &http.Client{Timeout: 2 * time.Second}
		resp, err := client.Get("http://" + info.addr + "/health/live")
		if err == nil {
			resp.Body.Close()
		}
	}()

	<-hungEntered
	cancel()

	select {
	case err := <-runErrCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded on forced shutdown, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for forced shutdown")
	}

	if !info.store.IsClosed() {
		t.Fatal("expected store to be closed even after forced shutdown timeout")
	}
}
