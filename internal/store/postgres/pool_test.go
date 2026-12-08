package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
)

type stubNetTimeoutErr struct{}

func (stubNetTimeoutErr) Error() string   { return "i/o timeout" }
func (stubNetTimeoutErr) Timeout() bool   { return true }
func (stubNetTimeoutErr) Temporary() bool { return true }

func closedLocalAddress(t *testing.T) string {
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

func TestNewPoolConfigurationAndOptionBStartup(t *testing.T) {
	addr := closedLocalAddress(t)
	cfg := config.DatabaseConfig{
		DatabaseURL:       fmt.Sprintf("postgres://secret_user:secret_pass@%s/flowcore_test?sslmode=disable&token=tok_123", addr),
		MaxConns:          12,
		MinConns:          2,
		ConnectTimeout:    250 * time.Millisecond,
		QueryTimeout:      4 * time.Second,
		HealthTimeout:     150 * time.Millisecond,
		MaxConnLifetime:   20 * time.Minute,
		MaxConnIdleTime:   3 * time.Minute,
		HealthCheckPeriod: 45 * time.Second,
	}

	// Option B: New must succeed immediately without blocking or failing even when
	// PostgreSQL is unreachable and MinConns > 0.
	start := time.Now()
	store, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New failed during unreachable-DB startup: %v", err)
	}
	defer store.Close()

	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("New took %s, expected non-blocking Option B startup", elapsed)
	}

	if store.Pool() == nil {
		t.Fatal("Pool() returned nil")
	}

	poolCfg := store.Pool().Config()
	if poolCfg.MaxConns != 12 || poolCfg.MinConns != 2 {
		t.Fatalf("pool bounds = (%d, %d), want (12, 2)", poolCfg.MaxConns, poolCfg.MinConns)
	}
	if poolCfg.MaxConnLifetime != 20*time.Minute || poolCfg.MaxConnIdleTime != 3*time.Minute || poolCfg.HealthCheckPeriod != 45*time.Second {
		t.Fatalf("unexpected pool lifecycle config: %+v", poolCfg)
	}
	if poolCfg.ConnConfig.ConnectTimeout != 250*time.Millisecond {
		t.Fatalf("ConnectTimeout = %s, want 250ms", poolCfg.ConnConfig.ConnectTimeout)
	}
	if got := poolCfg.ConnConfig.RuntimeParams["application_name"]; got != "flowcore" {
		t.Fatalf("application_name = %q, want flowcore", got)
	}

	timeouts := store.Timeouts()
	if timeouts.Connect != 250*time.Millisecond || timeouts.Query != 4*time.Second || timeouts.Health != 150*time.Millisecond {
		t.Fatalf("unexpected Timeouts(): %+v", timeouts)
	}

	stats := store.Stats()
	if stats.MaxConns != 12 {
		t.Fatalf("Stats().MaxConns = %d, want 12", stats.MaxConns)
	}

	// Ping against closed local port must fail cleanly with sanitized ReasonDatabaseUnavailable.
	err = store.Ping(context.Background())
	if err == nil {
		t.Fatal("expected Ping to fail against closed local port")
	}
	if !errors.Is(err, ErrDatabaseUnavailable) && !errors.Is(err, ErrDatabaseTimeout) {
		t.Fatalf("unexpected Ping error: %v", err)
	}
	for _, secret := range []string{"secret_user", "secret_pass", "tok_123"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("Ping error leaked secret %q: %v", secret, err)
		}
	}

	// Close is idempotent and marks store shutting down.
	store.Close()
	store.Close()
	if !store.IsClosed() {
		t.Fatal("expected IsClosed() == true after Close()")
	}
	err = store.Ping(context.Background())
	if !errors.Is(err, ErrShuttingDown) || ReasonOf(err) != ReasonShuttingDown {
		t.Fatalf("Ping after Close = (%v, reason=%q), want shutting_down", err, ReasonOf(err))
	}
}

func TestNewValidationRejections(t *testing.T) {
	cfg := config.DefaultDatabaseConfig("postgres://u:p@127.0.0.1:5432/flowcore")
	if _, err := New(nil, cfg); err == nil { //nolint:staticcheck // testing nil context guard
		t.Fatal("expected error for nil context")
	}

	badCfg := config.DefaultDatabaseConfig("postgres://secret_user:secret_pass@127.0.0.1:5432/flowcore?sslmode=bogus&token=tok_secret")
	_, err := New(context.Background(), badCfg)
	if err == nil {
		t.Fatal("expected error for invalid config")
	}
	for _, secret := range []string{"secret_user", "secret_pass", "tok_secret"} {
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("New validation error leaked secret %q: %v", secret, err)
		}
	}
}

func TestPingTimeoutOnStalledListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- c
		}
	}()
	t.Cleanup(func() {
		close(accepted)
		for c := range accepted {
			_ = c.Close()
		}
	})

	cfg := config.DatabaseConfig{
		DatabaseURL:       fmt.Sprintf("postgres://secret_user:secret_pass@%s/flowcore_test?sslmode=disable", ln.Addr().String()),
		MaxConns:          2,
		MinConns:          0,
		ConnectTimeout:    2 * time.Second,
		QueryTimeout:      2 * time.Second,
		HealthTimeout:     60 * time.Millisecond,
		MaxConnLifetime:   5 * time.Minute,
		MaxConnIdleTime:   1 * time.Minute,
		HealthCheckPeriod: 30 * time.Second,
	}

	store, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer store.Close()

	err = store.Ping(context.Background())
	if err == nil {
		t.Fatal("expected Ping to time out on stalled socket")
	}
	if !errors.Is(err, ErrDatabaseTimeout) || ReasonOf(err) != ReasonDatabaseTimeout {
		t.Fatalf("got (%v, reason=%q), want database_timeout", err, ReasonOf(err))
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded unwrap, got %v", err)
	}
}

func TestTimeoutContextDerivation(t *testing.T) {
	cfg := config.DefaultDatabaseConfig("postgres://127.0.0.1:5432/flowcore")
	cfg.QueryTimeout = 500 * time.Millisecond
	cfg.HealthTimeout = 200 * time.Millisecond

	store, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	defer store.Close()

	// No caller deadline -> applies QueryTimeout / HealthTimeout.
	qCtx, qCancel := store.WithQueryTimeout(context.Background())
	defer qCancel()
	qDeadline, ok := qCtx.Deadline()
	if !ok {
		t.Fatal("expected query deadline")
	}
	if rem := time.Until(qDeadline); rem <= 250*time.Millisecond || rem > 550*time.Millisecond {
		t.Fatalf("query deadline remaining = %s, want ~500ms", rem)
	}

	hCtx, hCancel := store.WithHealthTimeout(context.Background())
	defer hCancel()
	hDeadline, ok := hCtx.Deadline()
	if !ok {
		t.Fatal("expected health deadline")
	}
	if rem := time.Until(hDeadline); rem <= 50*time.Millisecond || rem > 250*time.Millisecond {
		t.Fatalf("health deadline remaining = %s, want ~200ms", rem)
	}

	// Shorter caller deadline must never be extended.
	shortParent, shortCancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer shortCancel()
	parentDeadline, _ := shortParent.Deadline()

	boundedQ, cancelBQ := store.WithQueryTimeout(shortParent)
	defer cancelBQ()
	gotQDeadline, _ := boundedQ.Deadline()
	if gotQDeadline.After(parentDeadline.Add(time.Millisecond)) {
		t.Fatalf("WithQueryTimeout extended shorter caller deadline: got %v > %v", gotQDeadline, parentDeadline)
	}

	boundedH, cancelBH := store.WithHealthTimeout(shortParent)
	defer cancelBH()
	gotHDeadline, _ := boundedH.Deadline()
	if gotHDeadline.After(parentDeadline.Add(time.Millisecond)) {
		t.Fatalf("WithHealthTimeout extended shorter caller deadline: got %v > %v", gotHDeadline, parentDeadline)
	}

	// Longer caller deadline must be tightened to HealthTimeout.
	longParent, longCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer longCancel()
	tightH, cancelTH := store.WithHealthTimeout(longParent)
	defer cancelTH()
	tightDeadline, _ := tightH.Deadline()
	if rem := time.Until(tightDeadline); rem > 250*time.Millisecond {
		t.Fatalf("WithHealthTimeout did not tighten longer caller deadline: remaining=%s", rem)
	}
}

func TestSQLStateAndErrorClassification(t *testing.T) {
	if ClassifyError("op", nil) != nil {
		t.Fatal("ClassifyError(nil) should return nil")
	}
	if ReasonOf(nil) != "" {
		t.Fatal("ReasonOf(nil) should return empty string")
	}
	if IsRetryable(nil) {
		t.Fatal("IsRetryable(nil) should return false")
	}

	sqlCases := []struct {
		code      string
		reason    string
		retryable bool
		sentinel  error
	}{
		{"42501", ReasonPermissionDenied, false, ErrPermissionDenied},
		{"3F000", ReasonSchemaMissing, false, ErrSchemaMissing},
		{"42P01", ReasonSchemaMissing, false, ErrSchemaMissing},
		{"42703", ReasonSchemaMissing, false, ErrSchemaMissing},
		{"57P01", ReasonDatabaseUnavailable, false, ErrDatabaseUnavailable},
		{"57P02", ReasonDatabaseUnavailable, false, ErrDatabaseUnavailable},
		{"57P03", ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"08000", ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"08001", ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"08003", ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"08006", ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"57014", ReasonDatabaseTimeout, false, ErrDatabaseTimeout},
		{"40001", "", true, nil},
		{"40P01", "", true, nil},
		{"23505", "", false, nil},
	}

	for _, tc := range sqlCases {
		t.Run("sqlstate_"+tc.code, func(t *testing.T) {
			pgErr := &pgconn.PgError{Code: tc.code, Message: "pg error"}
			classified := ClassifyError("query", pgErr)
			if got := ReasonOf(classified); got != tc.reason {
				t.Fatalf("ReasonOf = %q, want %q", got, tc.reason)
			}
			if got := ReasonOf(pgErr); got != tc.reason {
				t.Fatalf("raw ReasonOf = %q, want %q", got, tc.reason)
			}
			if got := SQLState(classified); got != tc.code {
				t.Fatalf("SQLState = %q, want %q", got, tc.code)
			}
			if got := IsRetryable(classified); got != tc.retryable {
				t.Fatalf("IsRetryable(classified) = %v, want %v", got, tc.retryable)
			}
			if got := IsRetryable(pgErr); got != tc.retryable {
				t.Fatalf("IsRetryable(raw) = %v, want %v", got, tc.retryable)
			}
			if tc.sentinel != nil && !errors.Is(classified, tc.sentinel) {
				t.Fatalf("expected errors.Is(classified, %v)", tc.sentinel)
			}
			var unwrapped *pgconn.PgError
			if !errors.As(classified, &unwrapped) || unwrapped.Code != tc.code {
				t.Fatalf("expected errors.As to preserve PgError code %s", tc.code)
			}
		})
	}

	nonSQLCases := []struct {
		name      string
		err       error
		reason    string
		retryable bool
		sentinel  error
	}{
		{"deadline_exceeded", context.DeadlineExceeded, ReasonDatabaseTimeout, false, ErrDatabaseTimeout},
		{"net_timeout", &net.OpError{Op: "read", Err: stubNetTimeoutErr{}}, ReasonDatabaseTimeout, false, ErrDatabaseTimeout},
		{"closed_pool", puddle.ErrClosedPool, ReasonShuttingDown, false, ErrShuttingDown},
		{"shutting_down_sentinel", ErrShuttingDown, ReasonShuttingDown, false, ErrShuttingDown},
		{"schema_incompatible", ErrSchemaIncompatible, ReasonSchemaIncompatible, false, ErrSchemaIncompatible},
		{"eof", io.EOF, ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"unexpected_eof", io.ErrUnexpectedEOF, ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"net_closed", net.ErrClosed, ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"conn_closed", pgconn.ErrConnClosed, ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"conn_refused", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"conn_reset", &net.OpError{Op: "read", Err: syscall.ECONNRESET}, ReasonDatabaseUnavailable, true, ErrDatabaseUnavailable},
		{"ctx_canceled", context.Canceled, ReasonDatabaseUnavailable, false, ErrDatabaseUnavailable},
	}

	for _, tc := range nonSQLCases {
		t.Run(tc.name, func(t *testing.T) {
			classified := ClassifyError("exec", tc.err)
			if got := ReasonOf(classified); got != tc.reason {
				t.Fatalf("ReasonOf = %q, want %q", got, tc.reason)
			}
			if got := IsRetryable(classified); got != tc.retryable {
				t.Fatalf("IsRetryable(classified) = %v, want %v", got, tc.retryable)
			}
			if got := IsRetryable(tc.err); got != tc.retryable {
				t.Fatalf("IsRetryable(raw) = %v, want %v", got, tc.retryable)
			}
			if !errors.Is(classified, tc.sentinel) {
				t.Fatalf("expected errors.Is(classified, %v)", tc.sentinel)
			}
		})
	}
}

func TestClassifyErrorRedactsDriverCredentials(t *testing.T) {
	connCfg, err := pgconn.ParseConfig("postgres://secret_user:secret_pass@127.0.0.1:5432/secret_db?sslmode=disable")
	if err != nil {
		t.Fatalf("ParseConfig: %v", err)
	}

	// Construct a driver ConnectError wrapping a dial refusal.
	driverConnErr := &pgconn.ConnectError{
		Config: connCfg,
	}
	// Wrap inside a formatted error as pgx/puddle can do.
	wrapped := fmt.Errorf("connect failed: %w", driverConnErr)
	classified := ClassifyError("ping", wrapped)

	rendered := fmt.Sprintf("%v | %+v", classified, classified)
	for _, secret := range []string{"secret_user", "secret_pass", "secret_db"} {
		if strings.Contains(rendered, secret) {
			t.Fatalf("classified error leaked %q: %s", secret, rendered)
		}
	}
	if ReasonOf(classified) != ReasonDatabaseUnavailable {
		t.Fatalf("ReasonOf = %q, want %q", ReasonOf(classified), ReasonDatabaseUnavailable)
	}

	// Ensure ParseConfigError carrying raw DSN is also stripped completely.
	parseErr := pgconn.NewParseConfigError("postgres://secret_user:secret_pass@127.0.0.1:5432/secret_db?token=tok_leak", "bad param", nil)
	classifiedParse := ClassifyError("config", parseErr)
	renderedParse := fmt.Sprintf("%v | %+v", classifiedParse, classifiedParse)
	for _, secret := range []string{"secret_user", "secret_pass", "secret_db", "tok_leak"} {
		if strings.Contains(renderedParse, secret) {
			t.Fatalf("classified parse error leaked %q: %s", secret, renderedParse)
		}
	}
}
