package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
)

func TestShutdownStateAndGating(t *testing.T) {
	var nilStore *Store
	nilStore.MarkShuttingDown()
	if !nilStore.IsShuttingDown() {
		t.Fatal("nil Store must report IsShuttingDown() == true")
	}
	if err := nilStore.CheckReadiness(context.Background()); ReasonOf(err) != ReasonShuttingDown {
		t.Fatalf("nil Store CheckReadiness reason = %q, want shutting_down", ReasonOf(err))
	}

	var calls atomic.Int32
	s := &Store{
		timeouts: Timeouts{Health: 200 * time.Millisecond},
		readinessProbe: func(context.Context) error {
			calls.Add(1)
			return nil
		},
	}

	if s.IsShuttingDown() {
		t.Fatal("new Store should not be shutting down")
	}
	if err := s.CheckReadiness(context.Background()); err != nil {
		t.Fatalf("CheckReadiness failed: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1", calls.Load())
	}

	s.MarkShuttingDown()
	if !s.IsShuttingDown() {
		t.Fatal("expected IsShuttingDown() == true after MarkShuttingDown()")
	}
	if s.IsClosed() {
		t.Fatal("MarkShuttingDown() must not close pool prematurely")
	}

	err := s.CheckReadiness(context.Background())
	if !errors.Is(err, ErrShuttingDown) || ReasonOf(err) != ReasonShuttingDown {
		t.Fatalf("CheckReadiness during shutdown = (%v, reason=%q), want shutting_down", err, ReasonOf(err))
	}
	if calls.Load() != 1 {
		t.Fatalf("probe must not run after MarkShuttingDown(), calls = %d", calls.Load())
	}
}

func TestCheckReadinessSingleFlightCoalescing(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var probeCalls atomic.Int32

	s := &Store{
		timeouts: Timeouts{Health: time.Second},
		readinessProbe: func(ctx context.Context) error {
			if probeCalls.Add(1) == 1 {
				close(entered)
			}
			select {
			case <-release:
				return NewError("readiness", ReasonSchemaMissing, "", false, ErrSchemaMissing)
			case <-ctx.Done():
				return ClassifyError("readiness", ctx.Err())
			}
		},
	}

	const workers = 12
	var wg sync.WaitGroup
	errs := make([]error, workers)

	// Start first caller so the probe is definitely in flight.
	wg.Add(1)
	go func() {
		defer wg.Done()
		errs[0] = s.CheckReadiness(context.Background())
	}()

	<-entered

	// Launch remaining concurrent callers while probe is in flight.
	for i := 1; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = s.CheckReadiness(context.Background())
		}()
	}

	// Give concurrent callers a moment to block on the shared call before releasing.
	time.Sleep(20 * time.Millisecond)
	close(release)
	wg.Wait()

	if got := probeCalls.Load(); got != 1 {
		t.Fatalf("concurrent CheckReadiness executed %d probes, want 1", got)
	}
	for i, err := range errs {
		if !errors.Is(err, ErrSchemaMissing) || ReasonOf(err) != ReasonSchemaMissing {
			t.Fatalf("caller %d got (%v, reason=%q), want schema_missing", i, err, ReasonOf(err))
		}
	}
}

func TestCheckReadinessSequentialCallsNeverUseStaleCache(t *testing.T) {
	var seq atomic.Int32
	s := &Store{
		timeouts: Timeouts{Health: 200 * time.Millisecond},
		readinessProbe: func(context.Context) error {
			switch seq.Add(1) {
			case 1:
				return NewError("readiness", ReasonDatabaseUnavailable, "", true, ErrDatabaseUnavailable)
			case 2:
				return nil
			default:
				return NewError("readiness", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
			}
		},
	}

	if err := s.CheckReadiness(context.Background()); ReasonOf(err) != ReasonDatabaseUnavailable {
		t.Fatalf("call 1 reason = %q, want database_unavailable", ReasonOf(err))
	}
	if err := s.CheckReadiness(context.Background()); err != nil {
		t.Fatalf("call 2 expected nil, got %v", err)
	}
	if err := s.CheckReadiness(context.Background()); ReasonOf(err) != ReasonSchemaIncompatible {
		t.Fatalf("call 3 reason = %q, want schema_incompatible", ReasonOf(err))
	}
	if seq.Load() != 3 {
		t.Fatalf("probe count = %d, want 3", seq.Load())
	}
}

func TestCheckReadinessCallerCancelDoesNotAbortSharedProbe(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var probeCtxErr atomic.Value

	s := &Store{
		timeouts: Timeouts{Health: time.Second},
		readinessProbe: func(ctx context.Context) error {
			close(entered)
			select {
			case <-release:
				if ctx.Err() != nil {
					probeCtxErr.Store(ctx.Err())
					return ClassifyError("readiness", ctx.Err())
				}
				return nil
			case <-ctx.Done():
				probeCtxErr.Store(ctx.Err())
				return ClassifyError("readiness", ctx.Err())
			}
		},
	}

	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()

	errChA := make(chan error, 1)
	go func() {
		errChA <- s.CheckReadiness(ctxA)
	}()

	<-entered

	errChB := make(chan error, 1)
	go func() {
		errChB <- s.CheckReadiness(context.Background())
	}()

	time.Sleep(15 * time.Millisecond)
	cancelA()

	errA := <-errChA
	if ReasonOf(errA) != ReasonDatabaseUnavailable || !errors.Is(errA, context.Canceled) {
		t.Fatalf("caller A got (%v, reason=%q), want canceled/database_unavailable", errA, ReasonOf(errA))
	}

	close(release)
	if errB := <-errChB; errB != nil {
		t.Fatalf("caller B expected nil despite caller A canceling, got %v", errB)
	}
	if v := probeCtxErr.Load(); v != nil {
		t.Fatalf("shared probe context should not have been canceled: %v", v)
	}
}

func TestCheckReadinessSharedProbeBoundedByHealthTimeout(t *testing.T) {
	s := &Store{
		timeouts: Timeouts{Health: 40 * time.Millisecond},
		readinessProbe: func(ctx context.Context) error {
			<-ctx.Done()
			return ClassifyError("readiness", ctx.Err())
		},
	}

	start := time.Now()
	err := s.CheckReadiness(context.Background())
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("CheckReadiness took %s, expected bounded health timeout", elapsed)
	}
	if !errors.Is(err, ErrDatabaseTimeout) || ReasonOf(err) != ReasonDatabaseTimeout {
		t.Fatalf("got (%v, reason=%q), want database_timeout", err, ReasonOf(err))
	}
}

func TestCheckReadinessPreExpiredContext(t *testing.T) {
	var calls atomic.Int32
	s := &Store{
		timeouts: Timeouts{Health: time.Second},
		readinessProbe: func(context.Context) error {
			calls.Add(1)
			return nil
		},
	}

	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	err := s.CheckReadiness(ctx)
	if ReasonOf(err) != ReasonDatabaseTimeout || !errors.Is(err, ErrDatabaseTimeout) {
		t.Fatalf("got (%v, reason=%q), want database_timeout", err, ReasonOf(err))
	}
	if calls.Load() != 0 {
		t.Fatalf("expected 0 probe calls on expired ctx, got %d", calls.Load())
	}
}

func TestCheckReadinessClosedPortRedacted(t *testing.T) {
	addr := closedLocalAddress(t)
	cfg := config.DefaultDatabaseConfig(fmt.Sprintf("postgres://secret_user:secret_pass@%s/flowcore_test?sslmode=disable", addr))
	cfg.ConnectTimeout = 150 * time.Millisecond
	cfg.HealthTimeout = 150 * time.Millisecond

	store, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer store.Close()

	err = store.CheckReadiness(context.Background())
	if err == nil {
		t.Fatal("expected readiness failure against closed port")
	}
	if reason := ReasonOf(err); reason != ReasonDatabaseUnavailable && reason != ReasonDatabaseTimeout {
		t.Fatalf("ReasonOf = %q, want database_unavailable or database_timeout", reason)
	}
	for _, secret := range []string{"secret_user", "secret_pass"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("readiness error leaked %q: %v", secret, err)
		}
	}
}
