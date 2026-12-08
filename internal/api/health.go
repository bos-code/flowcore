package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync"

	"github.com/bos-code/flowcore/internal/store/postgres"
)

const reasonEngineNotConfigured = "engine_not_configured"

// ReadinessChecker verifies whether the backing database and schema are ready
// to serve requests.
type ReadinessChecker interface {
	CheckReadiness(ctx context.Context) error
}

type healthResponse struct {
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

type readinessTracker struct {
	mu        sync.Mutex
	hasState  bool
	lastReady bool
	lastState string
}

func (t *readinessTracker) logTransition(log *slog.Logger, ready bool, reason, sqlstate string) {
	if log == nil {
		return
	}
	state := "ready"
	if !ready {
		state = reason
	}

	t.mu.Lock()
	changed := !t.hasState || t.lastReady != ready || t.lastState != state
	prev := t.lastState
	if changed {
		t.hasState = true
		t.lastReady = ready
		t.lastState = state
	}
	t.mu.Unlock()

	if !changed {
		return
	}

	if ready {
		if prev == "" {
			log.Info("readiness state changed", "status", "ready")
			return
		}
		log.Info("readiness state changed", "status", "ready", "previous", prev)
		return
	}

	attrs := []slog.Attr{
		slog.String("status", "not_ready"),
		slog.String("reason", reason),
	}
	if sqlstate != "" {
		attrs = append(attrs, slog.String("sqlstate", sqlstate))
	}
	if prev != "" {
		attrs = append(attrs, slog.String("previous", prev))
	}
	log.LogAttrs(context.Background(), slog.LevelWarn, "readiness state changed", attrs...)
}

// Handler exposes the unconfigured health HTTP surface (readiness reports
// engine_not_configured).
func Handler() http.Handler {
	return NewHandler(nil, nil)
}

// NewHandler exposes the Phase 02 HTTP health endpoints backed by checker.
func NewHandler(checker ReadinessChecker, log *slog.Logger) http.Handler {
	mux := http.NewServeMux()
	tracker := &readinessTracker{}

	mux.HandleFunc("GET /health/live", func(w http.ResponseWriter, r *http.Request) {
		writeHealth(w, http.StatusOK, healthResponse{Status: "alive"})
	})

	mux.HandleFunc("GET /health/ready", func(w http.ResponseWriter, r *http.Request) {
		if checker == nil {
			tracker.logTransition(log, false, reasonEngineNotConfigured, "")
			writeHealth(w, http.StatusServiceUnavailable, healthResponse{
				Status: "not_ready",
				Reason: reasonEngineNotConfigured,
			})
			return
		}

		if err := checker.CheckReadiness(r.Context()); err != nil {
			reason := sanitizeReadinessReason(err)
			tracker.logTransition(log, false, reason, postgres.SQLState(err))
			writeHealth(w, http.StatusServiceUnavailable, healthResponse{
				Status: "not_ready",
				Reason: reason,
			})
			return
		}

		tracker.logTransition(log, true, "", "")
		writeHealth(w, http.StatusOK, healthResponse{Status: "ready"})
	})

	return mux
}

func sanitizeReadinessReason(err error) string {
	switch postgres.ReasonOf(err) {
	case postgres.ReasonDatabaseUnavailable,
		postgres.ReasonDatabaseTimeout,
		postgres.ReasonSchemaMissing,
		postgres.ReasonSchemaIncompatible,
		postgres.ReasonPermissionDenied,
		postgres.ReasonShuttingDown:
		return postgres.ReasonOf(err)
	default:
		return postgres.ReasonDatabaseUnavailable
	}
}

func writeHealth(w http.ResponseWriter, code int, resp healthResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}
