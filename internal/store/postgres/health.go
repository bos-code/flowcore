package postgres

import (
	"context"
)

type readinessCall struct {
	done chan struct{}
	err  error
}

// MarkShuttingDown gates readiness checks to immediately report shutting_down
// while in-flight HTTP requests drain before the connection pool is closed.
func (s *Store) MarkShuttingDown() {
	if s == nil {
		return
	}
	s.shuttingDown.Store(true)
}

// IsShuttingDown reports whether MarkShuttingDown or Close has been called.
func (s *Store) IsShuttingDown() bool {
	if s == nil {
		return true
	}
	return s.shuttingDown.Load() || s.closed.Load()
}

// CheckReadiness verifies live PostgreSQL connectivity and schema compatibility.
// Concurrent callers share a single in-flight probe bounded by the Store's
// health timeout, while sequential calls always execute a fresh probe.
func (s *Store) CheckReadiness(ctx context.Context) error {
	if s.IsShuttingDown() {
		return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return ClassifyError("readiness", err)
	}

	s.readinessMu.Lock()
	if s.IsShuttingDown() {
		s.readinessMu.Unlock()
		return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	call := s.inFlightReadiness
	if call == nil {
		call = &readinessCall{done: make(chan struct{})}
		s.inFlightReadiness = call
		go s.executeReadinessCall(call)
	}
	s.readinessMu.Unlock()

	select {
	case <-call.done:
		if s.IsShuttingDown() {
			return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return call.err
	case <-ctx.Done():
		if s.IsShuttingDown() {
			return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return ClassifyError("readiness", ctx.Err())
	}
}

func (s *Store) executeReadinessCall(call *readinessCall) {
	probeCtx, cancel := s.WithHealthTimeout(context.Background())
	defer cancel()

	probe := s.runReadinessProbe
	if s.readinessProbe != nil {
		probe = s.readinessProbe
	}
	err := probe(probeCtx)

	s.readinessMu.Lock()
	call.err = err
	if s.inFlightReadiness == call {
		s.inFlightReadiness = nil
	}
	s.readinessMu.Unlock()
	close(call.done)
}

func (s *Store) runReadinessProbe(ctx context.Context) error {
	if s.IsShuttingDown() {
		return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	if err := s.Ping(ctx); err != nil {
		if s.IsShuttingDown() {
			return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return ClassifyError("readiness", err)
	}
	if err := s.VerifySchema(ctx); err != nil {
		if s.IsShuttingDown() {
			return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return ClassifyError("readiness", err)
	}
	if s.IsShuttingDown() {
		return NewError("readiness", ReasonShuttingDown, "", false, ErrShuttingDown)
	}
	return nil
}
