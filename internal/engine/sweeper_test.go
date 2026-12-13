package engine

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

type fakeSweepStore struct {
	mu       sync.Mutex
	results  []int   // recovered per call; the last value repeats
	errs     []error // error per call; nil past the end
	calls    int
	batches  []int
	delays   []time.Duration
	blockCtx bool // block until ctx is done, then return ctx.Err()
	called   chan struct{}
}

func (f *fakeSweepStore) SweepExpiredLeases(ctx context.Context, batch int, backoff postgres.BackoffFunc) (int, error) {
	f.mu.Lock()
	i := f.calls
	f.calls++
	f.batches = append(f.batches, batch)
	if backoff != nil {
		f.delays = append(f.delays, backoff(1))
	}
	block := f.blockCtx
	ch := f.called
	n := 0
	if len(f.results) > 0 {
		n = f.results[min(i, len(f.results)-1)]
	}
	var err error
	if i < len(f.errs) {
		err = f.errs[i]
	}
	f.mu.Unlock()
	if ch != nil {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	if block {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return n, err
}

func (f *fakeSweepStore) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type fixedRand struct{ v int64 }

func (r fixedRand) Int64N(n int64) int64 { return min(r.v, n-1) }

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func testCfg(interval time.Duration, batch int) config.ExecutionConfig {
	cfg := config.DefaultExecutionConfig()
	cfg.SweepInterval = interval
	cfg.SweepBatch = batch
	return cfg
}

func TestSweepOnceDrainsFullBatches(t *testing.T) {
	f := &fakeSweepStore{results: []int{10, 10, 3}}
	s := NewSweeper(f, testCfg(time.Second, 10), fixedRand{0}, nil)
	if got := s.SweepOnce(context.Background()); got != 23 {
		t.Fatalf("SweepOnce = %d, want 23", got)
	}
	if f.callCount() != 3 {
		t.Fatalf("calls = %d, want 3 (stop after a short batch)", f.callCount())
	}
	for _, b := range f.batches {
		if b != 10 {
			t.Fatalf("batch = %d, want 10", b)
		}
	}
}

func TestSweepOnceUsesConfiguredBackoff(t *testing.T) {
	f := &fakeSweepStore{results: []int{0}}
	cfg := testCfg(time.Second, 5)
	cfg.BackoffBase = 2 * time.Second
	cfg.BackoffCap = time.Minute
	// fixedRand at its maximum gives the full-jitter ceiling for attempt 1.
	s := NewSweeper(f, cfg, fixedRand{1 << 62}, nil)
	s.SweepOnce(context.Background())
	if len(f.delays) != 1 || f.delays[0] != 2*time.Second {
		t.Fatalf("backoff(1) = %v, want [2s]", f.delays)
	}
}

func TestSweepOnceLogsErrorWithoutDetail(t *testing.T) {
	var logs syncBuf
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	f := &fakeSweepStore{results: []int{5}, errs: []error{nil, errors.New("dial postgres://user:secret_pass@db")}}
	s := NewSweeper(f, testCfg(time.Second, 5), fixedRand{0}, log)
	if got := s.SweepOnce(context.Background()); got != 5 {
		t.Fatalf("SweepOnce = %d, want 5 (counted before the error)", got)
	}
	out := logs.String()
	if !strings.Contains(out, "lease sweep failed") || !strings.Contains(out, `"reason":`) {
		t.Fatalf("missing failure log: %s", out)
	}
	if strings.Contains(out, "secret_pass") || strings.Contains(out, "dial postgres") {
		t.Fatalf("log leaked error detail: %s", out)
	}
	if !strings.Contains(out, `"count":5`) {
		t.Fatalf("missing recovered count: %s", out)
	}
}

func TestSweeperKeepsRunningAfterErrors(t *testing.T) {
	f := &fakeSweepStore{errs: []error{errors.New("boom"), errors.New("boom")}, called: make(chan struct{}, 1)}
	s := NewSweeper(f, testCfg(config.MinSweepInterval, 5), fixedRand{0}, nil)
	s.Start(context.Background())
	defer s.Stop()
	deadline := time.After(5 * time.Second)
	for f.callCount() < 3 {
		select {
		case <-f.called:
		case <-deadline:
			t.Fatalf("sweeper stopped after errors: %d calls", f.callCount())
		}
	}
}

func TestSweeperStopCancelsInFlightSweep(t *testing.T) {
	var logs syncBuf
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	f := &fakeSweepStore{blockCtx: true, called: make(chan struct{}, 1)}
	s := NewSweeper(f, testCfg(config.MinSweepInterval, 5), fixedRand{0}, log)
	s.Start(context.Background())
	select {
	case <-f.called:
	case <-time.After(5 * time.Second):
		t.Fatal("sweep never started")
	}
	stopped := make(chan struct{})
	go func() { s.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return while a sweep was in flight")
	}
	s.Stop() // second Stop is a no-op
	if strings.Contains(logs.String(), "lease sweep failed") {
		t.Fatalf("cancellation logged as a failure: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "lease sweeper stopped") {
		t.Fatalf("missing stop log: %s", logs.String())
	}
}

func TestSweeperStopBeforeStartAndParentCancel(t *testing.T) {
	s := NewSweeper(&fakeSweepStore{}, testCfg(time.Second, 5), nil, nil)
	s.Stop() // never started: returns at once

	f := &fakeSweepStore{}
	s = NewSweeper(f, testCfg(time.Minute, 5), nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	s.Start(ctx)
	s.Start(ctx) // second Start is a no-op
	cancel()
	done := make(chan struct{})
	go func() { s.Stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop hung after parent context was cancelled")
	}
	if f.callCount() != 0 {
		t.Fatalf("swept %d times before the first tick", f.callCount())
	}
}

func TestNextDelayJitterBounds(t *testing.T) {
	cfg := testCfg(5*time.Second, 5)
	lo := NewSweeper(nil, cfg, fixedRand{0}, nil).nextDelay()
	hi := NewSweeper(nil, cfg, fixedRand{1 << 62}, nil).nextDelay()
	if lo != 4*time.Second || hi != 6*time.Second {
		t.Fatalf("jitter bounds = [%v, %v], want [4s, 6s]", lo, hi)
	}
	for range 1000 {
		d := NewSweeper(nil, cfg, nil, nil).nextDelay()
		if d < 4*time.Second || d > 6*time.Second {
			t.Fatalf("delay %v outside ±20%%", d)
		}
	}
}
