// Package engine runs the server-side background work of cmd/flowcore.
//
// Phase 04 has one job here: the expired-lease sweeper (PHASE_04 §6.6). Every
// API server runs one. The store's claim query uses FOR UPDATE SKIP LOCKED, so
// several sweepers never recover the same lease twice and no leader election
// is needed.
package engine

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

// SweepStore is the store method the sweeper needs.
type SweepStore interface {
	SweepExpiredLeases(ctx context.Context, batch int, backoff postgres.BackoffFunc) (int, error)
}

type globalRand struct{}

func (globalRand) Int64N(n int64) int64 { return rand.Int64N(n) }

// Sweeper moves tasks whose lease expired back to retry_wait (or failed when
// attempts are exhausted). It is at-least-once recovery: a recovered task may
// run again on another worker.
type Sweeper struct {
	store    SweepStore
	interval time.Duration
	batch    int
	policy   domain.BackoffPolicy
	rng      domain.RandSource
	log      *slog.Logger

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	done    chan struct{}
}

// NewSweeper builds a sweeper from cfg. A nil rng uses math/rand/v2; a nil
// logger discards logs.
func NewSweeper(store SweepStore, cfg config.ExecutionConfig, rng domain.RandSource, log *slog.Logger) *Sweeper {
	if rng == nil {
		rng = globalRand{}
	}
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	return &Sweeper{
		store:    store,
		interval: cfg.SweepInterval,
		batch:    cfg.SweepBatch,
		policy:   domain.BackoffPolicy{Base: cfg.BackoffBase, Cap: cfg.BackoffCap},
		rng:      rng,
		log:      log,
		done:     make(chan struct{}),
	}
}

// Start runs the sweep loop in a goroutine until Stop is called or ctx ends.
// It returns at once. Calling Start twice has no effect.
func (s *Sweeper) Start(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return
	}
	s.started = true
	ctx, s.cancel = context.WithCancel(ctx)
	go func() {
		defer close(s.done)
		s.run(ctx)
	}()
}

// Stop cancels the loop and waits for it to return. An in-flight sweep
// transaction is cancelled and rolls back; the leases it held stay expired and
// the next sweep (here or on another server) recovers them. Stop is safe to
// call more than once, and before Start.
func (s *Sweeper) Stop() {
	s.mu.Lock()
	started, cancel := s.started, s.cancel
	s.mu.Unlock()
	if !started {
		return
	}
	cancel()
	<-s.done
}

func (s *Sweeper) run(ctx context.Context) {
	s.log.Info("lease sweeper started", "interval", s.interval.String(), "batch", s.batch)
	defer s.log.Info("lease sweeper stopped")
	timer := time.NewTimer(s.nextDelay())
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		s.SweepOnce(ctx)
		timer.Reset(s.nextDelay())
	}
}

// SweepOnce recovers expired leases, batch by batch, until a batch comes back
// short or ctx ends. It returns how many tasks it recovered. Errors are logged
// and never returned: the next tick tries again.
func (s *Sweeper) SweepOnce(ctx context.Context) int {
	total := 0
	for ctx.Err() == nil {
		n, err := s.store.SweepExpiredLeases(ctx, s.batch, s.backoff)
		if err != nil { // the batch rolled back; nothing from it counts
			if ctx.Err() == nil && !errors.Is(err, context.Canceled) {
				reason := postgres.ReasonOf(err)
				if reason == "" {
					reason = "sweep_failed"
				}
				s.log.Warn("lease sweep failed", "reason", reason)
			}
			break
		}
		total += n
		if n < s.batch {
			break
		}
	}
	if total > 0 {
		s.log.Info("expired leases recovered", "count", total)
	}
	return total
}

func (s *Sweeper) backoff(failedAttempt int) time.Duration {
	return domain.Backoff(failedAttempt, s.policy, s.rng)
}

// nextDelay is the interval with ±20% jitter, so servers started together
// drift apart.
func (s *Sweeper) nextDelay() time.Duration {
	spread := int64(s.interval) * 2 / 5
	if spread <= 0 {
		return s.interval
	}
	return s.interval - time.Duration(spread/2) + time.Duration(s.rng.Int64N(spread+1))
}
