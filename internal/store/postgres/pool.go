package postgres

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Timeouts exposes the bounded query, health, and connect deadlines configured
// on a Store.
type Timeouts struct {
	Connect time.Duration
	Query   time.Duration
	Health  time.Duration
}

// PoolStats is a snapshot of bounded pgxpool metrics.
type PoolStats struct {
	AcquireCount            int64
	AcquireDuration         time.Duration
	AcquiredConns           int32
	CanceledAcquireCount    int64
	ConstructingConns       int32
	EmptyAcquireCount       int64
	EmptyAcquireWaitTime    time.Duration
	IdleConns               int32
	MaxConns                int32
	TotalConns              int32
	NewConnsCount           int64
	MaxLifetimeDestroyCount int64
	MaxIdleDestroyCount     int64
}

// Store owns an isolated, bounded PostgreSQL connection pool and its timeout
// configuration. Callers must invoke Close when shutting down.
type Store struct {
	pool              *pgxpool.Pool
	timeouts          Timeouts
	shuttingDown      atomic.Bool
	closed            atomic.Bool
	readinessMu       sync.Mutex
	inFlightReadiness *readinessCall
	readinessProbe    func(context.Context) error
}

// New validates cfg and constructs a bounded PostgreSQL connection pool without
// blocking startup on initial database reachability (Option B startup). Call
// Ping to verify live connectivity and schema/database readiness.
func New(ctx context.Context, cfg config.DatabaseConfig) (*Store, error) {
	if ctx == nil {
		return nil, errors.New("postgres store: context must not be nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		// Never return or wrap pgx's ParseConfigError, which embeds raw DSN text.
		return nil, errors.New("postgres store: invalid PostgreSQL connection configuration")
	}

	poolCfg.MaxConns = cfg.MaxConns
	poolCfg.MinConns = cfg.MinConns
	poolCfg.MaxConnLifetime = cfg.MaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.MaxConnIdleTime
	poolCfg.HealthCheckPeriod = cfg.HealthCheckPeriod
	poolCfg.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	if poolCfg.ConnConfig.RuntimeParams == nil {
		poolCfg.ConnConfig.RuntimeParams = make(map[string]string)
	}
	poolCfg.ConnConfig.RuntimeParams["application_name"] = "flowcore"

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, ClassifyError("new_pool", err)
	}

	return &Store{
		pool: pool,
		timeouts: Timeouts{
			Connect: cfg.ConnectTimeout,
			Query:   cfg.QueryTimeout,
			Health:  cfg.HealthTimeout,
		},
	}, nil
}

// Close shuts down the underlying pool. It is safe and idempotent to call
// multiple times.
func (s *Store) Close() {
	if s == nil {
		return
	}
	if s.closed.Swap(true) {
		return
	}
	if s.pool != nil {
		s.pool.Close()
	}
}

// IsClosed reports whether Close has been called on this Store.
func (s *Store) IsClosed() bool {
	if s == nil {
		return true
	}
	return s.closed.Load()
}

// Pool returns the owned *pgxpool.Pool for package-internal and store queries.
func (s *Store) Pool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

// Timeouts returns the Store's configured connect, query, and health timeouts.
func (s *Store) Timeouts() Timeouts {
	if s == nil {
		return Timeouts{}
	}
	return s.timeouts
}

// Stats returns a snapshot of the pool's connection statistics.
func (s *Store) Stats() PoolStats {
	if s == nil || s.pool == nil {
		return PoolStats{}
	}
	st := s.pool.Stat()
	if st == nil {
		return PoolStats{}
	}
	return PoolStats{
		AcquireCount:            st.AcquireCount(),
		AcquireDuration:         st.AcquireDuration(),
		AcquiredConns:           st.AcquiredConns(),
		CanceledAcquireCount:    st.CanceledAcquireCount(),
		ConstructingConns:       st.ConstructingConns(),
		EmptyAcquireCount:       st.EmptyAcquireCount(),
		EmptyAcquireWaitTime:    st.EmptyAcquireWaitTime(),
		IdleConns:               st.IdleConns(),
		MaxConns:                st.MaxConns(),
		TotalConns:              st.TotalConns(),
		NewConnsCount:           st.NewConnsCount(),
		MaxLifetimeDestroyCount: st.MaxLifetimeDestroyCount(),
		MaxIdleDestroyCount:     st.MaxIdleDestroyCount(),
	}
}

// WithQueryTimeout derives a context bounded by the Store's configured
// QueryTimeout, preserving any earlier deadline already present on ctx.
func (s *Store) WithQueryTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	var timeout time.Duration
	if s != nil {
		timeout = s.timeouts.Query
	}
	return withBoundedTimeout(ctx, timeout)
}

// WithHealthTimeout derives a context bounded by the Store's configured
// HealthTimeout, preserving any earlier deadline already present on ctx.
func (s *Store) WithHealthTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	var timeout time.Duration
	if s != nil {
		timeout = s.timeouts.Health
	}
	return withBoundedTimeout(ctx, timeout)
}

// Ping verifies live PostgreSQL connectivity by executing SELECT 1 within the
// Store's bounded health timeout.
func (s *Store) Ping(ctx context.Context) error {
	if s == nil || s.pool == nil || s.closed.Load() {
		return NewError("ping", ReasonShuttingDown, "", false, ErrShuttingDown)
	}

	probeCtx, cancel := s.WithHealthTimeout(ctx)
	defer cancel()

	var ok int
	if err := s.pool.QueryRow(probeCtx, "SELECT 1").Scan(&ok); err != nil {
		if s.closed.Load() {
			return NewError("ping", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return ClassifyError("ping", err)
	}
	return nil
}

func withBoundedTimeout(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		return context.WithCancel(ctx)
	}
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, timeout)
}
