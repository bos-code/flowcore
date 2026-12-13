// Command worker runs the Go SDK with synthetic handlers only, for tests and
// demos (PHASE_04 §4.2). Real applications import sdk/go/flowcore and register
// their own handlers.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/bos-code/flowcore/internal/testkit/effects"
	"github.com/bos-code/flowcore/sdk/go/flowcore"
)

// Synthetic task types.
const (
	TypeNoop          = "synthetic.noop"
	TypeSleep         = "synthetic.sleep"
	TypeFlaky         = "synthetic.flaky"
	TypePermanentFail = "synthetic.permanent_fail"
	TypeEffect        = "synthetic.effect"

	maxSleep = time.Minute
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.LookupEnv, log); err != nil {
		log.Error("worker stopped", "error", err.Error())
		os.Exit(1)
	}
}

func run(ctx context.Context, lookup func(string) (string, bool), log *slog.Logger) error {
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	get := func(k, def string) string {
		if v, ok := lookup(k); ok && v != "" {
			return v
		}
		return def
	}
	cfg := flowcore.WorkerConfig{
		BaseURL:  get("FLOWCORE_API_URL", "http://127.0.0.1:8080"),
		Token:    get("FLOWCORE_WORKER_TOKEN", ""),
		WorkerID: get("FLOWCORE_WORKER_ID", ""),
		Logger:   log,
	}
	if cfg.Token == "" {
		return errors.New("FLOWCORE_WORKER_TOKEN is required")
	}
	n, err := strconv.Atoi(get("FLOWCORE_WORKER_CONCURRENCY", "4"))
	if err != nil || n < 1 || n > 256 {
		return errors.New("FLOWCORE_WORKER_CONCURRENCY must be 1..256")
	}
	cfg.Concurrency = n
	if cfg.DrainTimeout, err = time.ParseDuration(get("FLOWCORE_WORKER_DRAIN_TIMEOUT", "25s")); err != nil || cfg.DrainTimeout <= 0 {
		return errors.New("FLOWCORE_WORKER_DRAIN_TIMEOUT must be a positive duration")
	}
	var store *effects.Store
	if dir := get("FLOWCORE_EFFECT_DIR", ""); dir != "" {
		if store, err = effects.Open(dir); err != nil {
			return fmt.Errorf("FLOWCORE_EFFECT_DIR: %w", err)
		}
	}

	w, err := flowcore.NewWorker(cfg)
	if err != nil {
		return err
	}
	register(w, store)
	log.Info("worker starting", "worker_id", w.ID(), "concurrency", cfg.Concurrency, "effects", store != nil)
	return w.Run(ctx)
}

// payload fields the synthetic handlers read.
type payload struct {
	Ms           int `json:"ms"`            // sleep, flaky, effect: wait before acting
	FailAttempts int `json:"fail_attempts"` // flaky: fail attempts 1..n, then succeed
}

func parse(t flowcore.Task) (payload, error) {
	var p payload
	if len(t.Payload) > 0 {
		if err := json.Unmarshal(t.Payload, &p); err != nil {
			return p, flowcore.Permanent(errors.New("payload is not a synthetic payload object"))
		}
	}
	return p, nil
}

func wait(ctx context.Context, ms int) error {
	// Cap before converting so a huge ms cannot overflow time.Duration.
	ms = min(max(ms, 0), int(maxSleep/time.Millisecond))
	d := time.Duration(ms) * time.Millisecond
	if d == 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func register(w *flowcore.Worker, store *effects.Store) {
	w.Handle(TypeNoop, func(context.Context, flowcore.Task) (json.RawMessage, error) { return nil, nil })
	w.Handle(TypeSleep, func(ctx context.Context, t flowcore.Task) (json.RawMessage, error) {
		p, err := parse(t)
		if err != nil {
			return nil, err
		}
		return nil, wait(ctx, p.Ms)
	})
	w.Handle(TypeFlaky, func(ctx context.Context, t flowcore.Task) (json.RawMessage, error) {
		p, err := parse(t)
		if err != nil {
			return nil, err
		}
		if err := wait(ctx, p.Ms); err != nil {
			return nil, err
		}
		if t.Attempt <= p.FailAttempts {
			return nil, fmt.Errorf("synthetic failure on attempt %d", t.Attempt)
		}
		return nil, nil
	})
	w.Handle(TypePermanentFail, func(context.Context, flowcore.Task) (json.RawMessage, error) {
		return nil, flowcore.Permanent(errors.New("synthetic permanent failure"))
	})
	if store == nil {
		return
	}
	w.Handle(TypeEffect, func(ctx context.Context, t flowcore.Task) (json.RawMessage, error) {
		p, err := parse(t)
		if err != nil {
			return nil, err
		}
		if err := wait(ctx, p.Ms); err != nil {
			return nil, err
		}
		applied, err := store.Apply(t.ID)
		if err != nil {
			return nil, err
		}
		return json.Marshal(map[string]bool{"applied": applied})
	})
}
