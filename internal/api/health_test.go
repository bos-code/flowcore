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
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/jackc/pgx/v5/pgconn"
)

type stubReadinessChecker struct {
	fn func(ctx context.Context) error
}

func (s stubReadinessChecker) CheckReadiness(ctx context.Context) error {
	return s.fn(ctx)
}

func decodeHealthBody(t *testing.T, w *httptest.ResponseRecorder) map[string]string {
	t.Helper()
	if got := w.Header().Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if got := w.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", got)
	}
	var body map[string]string
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid JSON %q: %v", w.Body.String(), err)
	}
	return body
}

func TestHealthNilChecker(t *testing.T) {
	t.Run("/health/live", func(t *testing.T) {
		w := httptest.NewRecorder()
		Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/live", nil))
		body := decodeHealthBody(t, w)
		if w.Code != http.StatusOK || body["status"] != "alive" {
			t.Fatalf("unexpected response: %d %s", w.Code, w.Body.String())
		}
		if _, hasReason := body["reason"]; hasReason {
			t.Fatalf("expected no reason key, got %v", body)
		}
	})

	t.Run("/health/ready", func(t *testing.T) {
		w := httptest.NewRecorder()
		Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
		body := decodeHealthBody(t, w)
		if w.Code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != "engine_not_configured" {
			t.Fatalf("unexpected response: %d %s", w.Code, w.Body.String())
		}
	})
}

func TestHealthLiveIgnoresDatabaseFailure(t *testing.T) {
	var checkerCalled atomic.Bool
	h := NewHandler(stubReadinessChecker{fn: func(context.Context) error {
		checkerCalled.Store(true)
		return postgres.NewError("readiness", postgres.ReasonDatabaseUnavailable, "", true, postgres.ErrDatabaseUnavailable)
	}}, nil)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/live", nil))
	body := decodeHealthBody(t, w)
	if w.Code != http.StatusOK || body["status"] != "alive" {
		t.Fatalf("unexpected response: %d %s", w.Code, w.Body.String())
	}
	if checkerCalled.Load() {
		t.Fatal("/health/live must not invoke ReadinessChecker")
	}
}

func TestHealthReadyHealthyAndAllFailureReasons(t *testing.T) {
	t.Run("ready", func(t *testing.T) {
		h := NewHandler(stubReadinessChecker{fn: func(context.Context) error {
			return nil
		}}, nil)

		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
		body := decodeHealthBody(t, w)
		if w.Code != http.StatusOK || body["status"] != "ready" {
			t.Fatalf("unexpected response: %d %s", w.Code, w.Body.String())
		}
		if _, hasReason := body["reason"]; hasReason {
			t.Fatalf("expected no reason field when ready, got %v", body)
		}
	})

	reasons := []struct {
		name   string
		err    error
		reason string
	}{
		{
			name:   "database_unavailable",
			err:    postgres.NewError("readiness", postgres.ReasonDatabaseUnavailable, "", true, postgres.ErrDatabaseUnavailable),
			reason: postgres.ReasonDatabaseUnavailable,
		},
		{
			name:   "database_timeout",
			err:    postgres.NewError("readiness", postgres.ReasonDatabaseTimeout, "", false, postgres.ErrDatabaseTimeout),
			reason: postgres.ReasonDatabaseTimeout,
		},
		{
			name:   "schema_missing",
			err:    postgres.NewError("readiness", postgres.ReasonSchemaMissing, "", false, postgres.ErrSchemaMissing),
			reason: postgres.ReasonSchemaMissing,
		},
		{
			name:   "schema_incompatible",
			err:    postgres.NewError("readiness", postgres.ReasonSchemaIncompatible, "", false, postgres.ErrSchemaIncompatible),
			reason: postgres.ReasonSchemaIncompatible,
		},
		{
			name:   "database_permission_denied",
			err:    postgres.NewError("readiness", postgres.ReasonPermissionDenied, "42501", false, postgres.ErrPermissionDenied),
			reason: postgres.ReasonPermissionDenied,
		},
		{
			name:   "shutting_down",
			err:    postgres.NewError("readiness", postgres.ReasonShuttingDown, "", false, postgres.ErrShuttingDown),
			reason: postgres.ReasonShuttingDown,
		},
		{
			name:   "unknown_sqlstate_falls_back_to_database_unavailable",
			err:    &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"},
			reason: postgres.ReasonDatabaseUnavailable,
		},
	}

	for _, tc := range reasons {
		t.Run(tc.name, func(t *testing.T) {
			h := NewHandler(stubReadinessChecker{fn: func(context.Context) error {
				return tc.err
			}}, nil)

			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
			body := decodeHealthBody(t, w)
			if w.Code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != tc.reason {
				t.Fatalf("got %d %s, want 503 not_ready reason=%s", w.Code, w.Body.String(), tc.reason)
			}
		})
	}
}

func TestHealthReadyNoCredentialOrRawErrorLeakage(t *testing.T) {
	var logBuf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logBuf, nil))

	rawSecretErr := fmt.Errorf("dial tcp db.internal.example:5432: postgres://secret_user:secret_pass@db.internal.example:5432/prod_db?token=tok_leak SELECT * FROM flowcore.jobs")
	h := NewHandler(stubReadinessChecker{fn: func(context.Context) error {
		return rawSecretErr
	}}, log)

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	body := decodeHealthBody(t, w)
	if w.Code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonDatabaseUnavailable {
		t.Fatalf("unexpected response: %d %s", w.Code, w.Body.String())
	}

	combined := w.Body.String() + "\n" + logBuf.String()
	for _, secret := range []string{"secret_user", "secret_pass", "db.internal.example", "prod_db", "tok_leak", "SELECT * FROM"} {
		if strings.Contains(combined, secret) {
			t.Fatalf("response or log leaked sensitive substring %q:\n%s", secret, combined)
		}
	}
}

func TestHealthReadyCanceledContextAndConcurrency(t *testing.T) {
	h := NewHandler(stubReadinessChecker{fn: func(ctx context.Context) error {
		if err := ctx.Err(); err != nil {
			return postgres.ClassifyError("readiness", err)
		}
		return nil
	}}, nil)

	t.Run("canceled_context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		req := httptest.NewRequest(http.MethodGet, "/health/ready", nil).WithContext(ctx)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		body := decodeHealthBody(t, w)
		if w.Code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonDatabaseUnavailable {
			t.Fatalf("unexpected response: %d %s", w.Code, w.Body.String())
		}
	})

	t.Run("concurrent_requests", func(t *testing.T) {
		const n = 20
		var wg sync.WaitGroup
		wg.Add(n)
		for i := 0; i < n; i++ {
			go func() {
				defer wg.Done()
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
				body := decodeHealthBody(t, w)
				if w.Code != http.StatusOK || body["status"] != "ready" {
					t.Errorf("unexpected response: %d %s", w.Code, w.Body.String())
				}
			}()
		}
		wg.Wait()
	})
}

func TestHealthReadyLogsTransitionsWithoutFlooding(t *testing.T) {
	var mu sync.Mutex
	var logBuf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&syncWriter{mu: &mu, buf: &logBuf}, nil))

	var currentErr atomic.Value
	setErr := func(err error) {
		if err == nil {
			currentErr.Store(errorWrapper{})
			return
		}
		currentErr.Store(errorWrapper{err: err})
	}
	setErr(postgres.NewError("readiness", postgres.ReasonSchemaMissing, "", false, postgres.ErrSchemaMissing))

	h := NewHandler(stubReadinessChecker{fn: func(context.Context) error {
		return currentErr.Load().(errorWrapper).err
	}}, log)

	callReady := func() {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/health/ready", nil))
	}

	// Repeated schema_missing calls should log only 1 transition.
	for i := 0; i < 5; i++ {
		callReady()
	}
	// Transition to ready, repeated 5 times -> +1 transition.
	setErr(nil)
	for i := 0; i < 5; i++ {
		callReady()
	}
	// Transition to database_unavailable, repeated 5 times -> +1 transition.
	setErr(errors.New("connection refused"))
	for i := 0; i < 5; i++ {
		callReady()
	}
	// Transition to shutting_down -> +1 transition.
	setErr(postgres.NewError("readiness", postgres.ReasonShuttingDown, "", false, postgres.ErrShuttingDown))
	callReady()

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 transition log lines (no flooding), got %d:\n%s", len(lines), logBuf.String())
	}
}

type errorWrapper struct {
	err error
}

type syncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func TestUnavailableSurface(t *testing.T) {
	for _, tc := range []struct {
		method, path string
		code         int
	}{
		{http.MethodPost, "/health/live", http.StatusMethodNotAllowed},
		{http.MethodPost, "/v1/jobs", http.StatusNotFound},
	} {
		w := httptest.NewRecorder()
		Handler().ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.code {
			t.Fatalf("%s %s: got %d", tc.method, tc.path, w.Code)
		}
	}
}
