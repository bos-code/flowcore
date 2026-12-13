//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

var itSeq atomic.Uint64

func requireIntegrationEnv(t *testing.T) string {
	t.Helper()
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		t.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required for PostgreSQL integration tests")
	}

	if raw := strings.TrimSpace(os.Getenv("FLOWCORE_DATABASE_URL")); raw != "" {
		return raw
	}

	host := strings.TrimSpace(os.Getenv("PGHOST"))
	port := strings.TrimSpace(os.Getenv("PGPORT"))
	user := strings.TrimSpace(os.Getenv("PGUSER"))
	db := strings.TrimSpace(os.Getenv("PGDATABASE"))
	pass := os.Getenv("PGPASSWORD")
	sslmode := strings.TrimSpace(os.Getenv("PGSSLMODE"))
	if sslmode == "" {
		sslmode = "disable"
	}
	if host == "" || port == "" || user == "" || db == "" {
		t.Fatal("FLOWCORE_DATABASE_URL or PGHOST/PGPORT/PGUSER/PGDATABASE must be set")
	}
	u := &url.URL{
		Scheme: "postgres",
		Host:   net.JoinHostPort(host, port),
		Path:   "/" + db,
	}
	if pass != "" {
		u.User = url.UserPassword(user, pass)
	} else {
		u.User = url.User(user)
	}
	q := url.Values{}
	q.Set("sslmode", sslmode)
	u.RawQuery = q.Encode()
	return u.String()
}

func withDatabaseInURL(t *testing.T, baseURL, dbName string) string {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse base database url: %v", err)
	}
	u.Path = "/" + dbName
	return u.String()
}

func withUserInURL(t *testing.T, baseURL, user, pass string) string {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse base database url: %v", err)
	}
	if pass != "" {
		u.User = url.UserPassword(user, pass)
	} else {
		u.User = url.User(user)
	}
	return u.String()
}

func withHostPortInURL(t *testing.T, baseURL, hostPort string) string {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse base database url: %v", err)
	}
	u.Host = hostPort
	return u.String()
}

func ensurePsqlOnPath(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("psql"); err == nil {
		return
	}
	if runtime.GOOS == "windows" {
		candidate := `C:\Program Files\PostgreSQL\18\bin`
		if _, err := os.Stat(filepath.Join(candidate, "psql.exe")); err == nil {
			t.Setenv("PATH", candidate+string(os.PathListSeparator)+os.Getenv("PATH"))
			return
		}
	}
	t.Fatal("psql binary not found on PATH")
}

func setPGEnvFromURL(t *testing.T, dsn string) {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	host := u.Hostname()
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	user := ""
	pass := ""
	if u.User != nil {
		user = u.User.Username()
		pass, _ = u.User.Password()
	}
	if user == "" {
		user = "flowcore"
	}
	db := strings.TrimPrefix(u.Path, "/")
	sslmode := u.Query().Get("sslmode")

	t.Setenv("PGHOST", host)
	t.Setenv("PGPORT", port)
	t.Setenv("PGUSER", user)
	t.Setenv("PGPASSWORD", pass)
	t.Setenv("PGDATABASE", db)
	if sslmode != "" {
		t.Setenv("PGSSLMODE", sslmode)
	}
}

func connectAdmin(ctx context.Context, adminURL string) (*pgx.Conn, error) {
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return pgx.Connect(cctx, adminURL)
}

func createTempDB(t *testing.T, adminURL string) (string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	conn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect admin db: %v", err)
	}
	defer conn.Close(context.Background())

	seq := itSeq.Add(1)
	dbName := fmt.Sprintf("flowcore_it_%d_%d", time.Now().UnixNano(), seq)
	ident := pgx.Identifier{dbName}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+ident); err != nil {
		t.Fatalf("CREATE DATABASE %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer dropCancel()
		c, err := connectAdmin(dropCtx, adminURL)
		if err != nil {
			t.Errorf("cleanup connect admin db: %v", err)
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(dropCtx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`, dbName)
		if _, err := c.Exec(dropCtx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)"); err != nil {
			t.Errorf("cleanup DROP DATABASE %s: %v", dbName, err)
		}
	})

	return dbName, withDatabaseInURL(t, adminURL, dbName)
}

func migrateTempDB(t *testing.T, dsn string) {
	t.Helper()
	ensurePsqlOnPath(t)
	setPGEnvFromURL(t, dsn)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	var buf bytes.Buffer
	if err := migrations.Apply(ctx, &buf, &buf); err != nil {
		t.Fatalf("migrations.Apply failed: %v\n%s", err, buf.String())
	}
}

func execOnDB(t *testing.T, dsn, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect db for exec: %v", err)
	}
	defer conn.Close(context.Background())
	if _, err := conn.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec %q failed: %v", sql, err)
	}
}

func queryCount(t *testing.T, dsn, sql string, args ...any) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect db for count: %v", err)
	}
	defer conn.Close(context.Background())
	var count int64
	if err := conn.QueryRow(ctx, sql, args...).Scan(&count); err != nil {
		t.Fatalf("query count %q failed: %v", sql, err)
	}
	return count
}

func newTestConfig(dsn string) config.DatabaseConfig {
	cfg := config.DefaultDatabaseConfig(dsn)
	cfg.ConnectTimeout = 2 * time.Second
	cfg.QueryTimeout = 3 * time.Second
	cfg.HealthTimeout = 1 * time.Second
	return cfg
}

// tcpFaultProxy forwards TCP traffic between a local loopback listener and a real
// PostgreSQL server, and supports hard socket/listener breaks and resumption.
type tcpFaultProxy struct {
	targetAddr string
	addr       string

	mu        sync.Mutex
	ln        net.Listener
	closed    bool
	conns     map[net.Conn]struct{}
	acceptWg  sync.WaitGroup
	sessionWg sync.WaitGroup
}

func newTCPFaultProxy(t *testing.T, targetAddr string) *tcpFaultProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &tcpFaultProxy{
		targetAddr: targetAddr,
		addr:       ln.Addr().String(),
		ln:         ln,
		conns:      make(map[net.Conn]struct{}),
	}
	p.startAcceptLoop(ln)
	t.Cleanup(p.Close)
	return p
}

func (p *tcpFaultProxy) Addr() string {
	return p.addr
}

func (p *tcpFaultProxy) startAcceptLoop(ln net.Listener) {
	p.acceptWg.Add(1)
	go func() {
		defer p.acceptWg.Done()
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			p.sessionWg.Add(1)
			go p.relay(client)
		}
	}()
}

func (p *tcpFaultProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.ln == nil {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *tcpFaultProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *tcpFaultProxy) relay(client net.Conn) {
	defer p.sessionWg.Done()
	dialer := net.Dialer{Timeout: 2 * time.Second}
	upstream, err := dialer.Dial("tcp", p.targetAddr)
	if err != nil {
		_ = client.Close()
		return
	}

	if !p.track(client) || !p.track(upstream) {
		p.untrack(client)
		p.untrack(upstream)
		_ = client.Close()
		_ = upstream.Close()
		return
	}

	var wg sync.WaitGroup
	wg.Add(2)
	pipe := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		_ = dst.Close()
		_ = src.Close()
	}
	go pipe(upstream, client)
	go pipe(client, upstream)
	wg.Wait()

	p.untrack(client)
	p.untrack(upstream)
}

func (p *tcpFaultProxy) Break() {
	p.mu.Lock()
	ln := p.ln
	p.ln = nil
	active := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		active = append(active, c)
	}
	p.conns = make(map[net.Conn]struct{})
	p.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	for _, c := range active {
		_ = c.Close()
	}
	p.acceptWg.Wait()
	p.sessionWg.Wait()
}

func (p *tcpFaultProxy) Resume() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.ln != nil {
		return nil
	}

	var ln net.Listener
	var err error
	deadline := time.Now().Add(time.Second)
	for {
		ln, err = net.Listen("tcp", p.addr)
		if err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if err != nil {
		return err
	}
	p.ln = ln
	p.startAcceptLoop(ln)
	return nil
}

func (p *tcpFaultProxy) Close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.Break()
}

func TestDB001_LiveConnectAndSelectOne(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, newTestConfig(dsn))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	if err := store.Ping(ctx); err != nil {
		t.Fatalf("store.Ping failed: %v", err)
	}

	qCtx, qCancel := store.WithQueryTimeout(ctx)
	defer qCancel()
	var one int
	if err := store.Pool().QueryRow(qCtx, "SELECT 1").Scan(&one); err != nil {
		t.Fatalf("SELECT 1 failed: %v", err)
	}
	if one != 1 {
		t.Fatalf("SELECT 1 = %d, want 1", one)
	}
	if st := store.Stats(); st.TotalConns < 1 {
		t.Fatalf("TotalConns = %d, want >= 1", st.TotalConns)
	}
}

func TestDB002_PoolConfigAndApplicationName(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cfg := newTestConfig(dsn)
	cfg.MinConns = 2
	cfg.MaxConns = 4
	cfg.MaxConnLifetime = 10 * time.Minute
	cfg.MaxConnIdleTime = 2 * time.Minute
	cfg.HealthCheckPeriod = 15 * time.Second

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	if err := store.Ping(ctx); err != nil {
		t.Fatalf("store.Ping failed: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for store.Stats().TotalConns < 2 && time.Now().Before(deadline) {
		time.Sleep(25 * time.Millisecond)
	}

	st := store.Stats()
	if st.TotalConns < 2 || st.TotalConns > 4 {
		t.Fatalf("Stats().TotalConns = %d, want [2..4]", st.TotalConns)
	}

	pgCount := queryCount(t, adminURL, `
		SELECT count(*)
		FROM pg_stat_activity
		WHERE datname = $1 AND application_name = 'flowcore'
	`, dbName)
	if pgCount < 2 || pgCount > 4 {
		t.Fatalf("pg_stat_activity application_name='flowcore' count = %d, want [2..4]", pgCount)
	}
}

func TestDB003_MissingDatabaseClassifiedAndRedacted(t *testing.T) {
	adminURL := requireIntegrationEnv(t)

	missingDB := fmt.Sprintf("flowcore_missing_db_%d", time.Now().UnixNano())
	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("parse adminURL: %v", err)
	}
	secrets := []string{missingDB}
	if u.User != nil {
		if user := u.User.Username(); user != "" {
			secrets = append(secrets, user)
		}
		if pass, ok := u.User.Password(); ok && pass != "" {
			secrets = append(secrets, pass)
		}
	}
	badDSN := withDatabaseInURL(t, adminURL, missingDB)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, newTestConfig(badDSN))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	err = store.Ping(ctx)
	if err == nil {
		t.Fatal("expected Ping to fail for nonexistent database")
	}
	if postgres.ReasonOf(err) != postgres.ReasonDatabaseUnavailable {
		t.Fatalf("ReasonOf = %q, want %q (err=%v)", postgres.ReasonOf(err), postgres.ReasonDatabaseUnavailable, err)
	}
	if postgres.SQLState(err) != "3D000" {
		t.Fatalf("SQLState = %q, want 3D000", postgres.SQLState(err))
	}
	if postgres.IsRetryable(err) {
		t.Fatal("expected missing database 3D000 not to be retryable")
	}
	rendered := fmt.Sprintf("%v | %+v", err, err)
	for _, secret := range secrets {
		if strings.Contains(rendered, secret) {
			t.Fatalf("error leaked %q: %s", secret, rendered)
		}
	}
}

func TestDB004_BadAuthCredentialsRedacted(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)

	const badUser = "flowcore_bad_user_004"
	const secretPass = "super_secret_password_004"
	badDSN := withUserInURL(t, dsn, badUser, secretPass)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, newTestConfig(badDSN))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	err = store.Ping(ctx)
	if err == nil {
		t.Fatal("expected Ping to fail for invalid auth credentials")
	}
	if postgres.ReasonOf(err) != postgres.ReasonPermissionDenied {
		t.Fatalf("ReasonOf = %q, want %q (err=%v)", postgres.ReasonOf(err), postgres.ReasonPermissionDenied, err)
	}
	code := postgres.SQLState(err)
	if code != "28000" && code != "28P01" {
		t.Fatalf("SQLState = %q, want 28000 or 28P01", code)
	}
	rendered := fmt.Sprintf("%v | %+v", err, err)
	for _, secret := range []string{badUser, secretPass} {
		if strings.Contains(rendered, secret) {
			t.Fatalf("auth error leaked %q: %s", secret, rendered)
		}
	}
}

func TestDB007_MigratedSchemaVerifiesCleanly(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, newTestConfig(dsn))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	if err := store.VerifySchema(ctx); err != nil {
		t.Fatalf("VerifySchema failed: %v", err)
	}
	if err := store.CheckReadiness(ctx); err != nil {
		t.Fatalf("CheckReadiness failed: %v", err)
	}
}

func TestDB008_MissingSchemaAndEmptyLedger(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("flowcore_schema_absent", func(t *testing.T) {
		_, dsn := createTempDB(t, adminURL)
		store, err := postgres.New(ctx, newTestConfig(dsn))
		if err != nil {
			t.Fatalf("postgres.New failed: %v", err)
		}
		defer store.Close()

		err = store.VerifySchema(ctx)
		if !errors.Is(err, postgres.ErrSchemaMissing) || postgres.ReasonOf(err) != postgres.ReasonSchemaMissing {
			t.Fatalf("VerifySchema = (%v, reason=%q), want schema_missing", err, postgres.ReasonOf(err))
		}
		if err := store.CheckReadiness(ctx); postgres.ReasonOf(err) != postgres.ReasonSchemaMissing {
			t.Fatalf("CheckReadiness reason = %q, want schema_missing", postgres.ReasonOf(err))
		}
	})

	t.Run("empty_ledger", func(t *testing.T) {
		_, dsn := createTempDB(t, adminURL)
		migrateTempDB(t, dsn)
		execOnDB(t, dsn, "TRUNCATE TABLE flowcore.schema_migrations")

		store, err := postgres.New(ctx, newTestConfig(dsn))
		if err != nil {
			t.Fatalf("postgres.New failed: %v", err)
		}
		defer store.Close()

		err = store.VerifySchema(ctx)
		if !errors.Is(err, postgres.ErrSchemaMissing) || postgres.ReasonOf(err) != postgres.ReasonSchemaMissing {
			t.Fatalf("VerifySchema = (%v, reason=%q), want schema_missing", err, postgres.ReasonOf(err))
		}
	})

	t.Run("dropped_tasks_table", func(t *testing.T) {
		_, dsn := createTempDB(t, adminURL)
		migrateTempDB(t, dsn)
		execOnDB(t, dsn, "DROP TABLE flowcore.tasks CASCADE")

		store, err := postgres.New(ctx, newTestConfig(dsn))
		if err != nil {
			t.Fatalf("postgres.New failed: %v", err)
		}
		defer store.Close()

		err = store.VerifySchema(ctx)
		if !errors.Is(err, postgres.ErrSchemaMissing) || postgres.ReasonOf(err) != postgres.ReasonSchemaMissing {
			t.Fatalf("VerifySchema = (%v, reason=%q), want schema_missing", err, postgres.ReasonOf(err))
		}
	})
}

func TestDB009_SchemaIncompatibleLedgerMutations(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	expected, err := migrations.Expected()
	if err != nil {
		t.Fatalf("migrations.Expected: %v", err)
	}
	if len(expected) == 0 {
		t.Fatal("expected at least 1 migration")
	}

	cases := []struct {
		name string
		sql  string
	}{
		{
			name: "checksum_mismatch",
			sql:  fmt.Sprintf("UPDATE flowcore.schema_migrations SET checksum = repeat('0', 64) WHERE version = %d", expected[0].Version),
		},
		{
			name: "wrong_name",
			sql:  fmt.Sprintf("UPDATE flowcore.schema_migrations SET name = '0001_tampered.sql' WHERE version = %d", expected[0].Version),
		},
		{
			name: "partial_missing_migration",
			sql:  fmt.Sprintf("DELETE FROM flowcore.schema_migrations WHERE version = %d; INSERT INTO flowcore.schema_migrations(version, name, checksum) VALUES (9998, '9998_partial.sql', repeat('b', 64))", expected[0].Version),
		},
		{
			name: "future_version_9999",
			sql:  "INSERT INTO flowcore.schema_migrations(version, name, checksum) VALUES (9999, '9999_future.sql', repeat('a', 64))",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, dsn := createTempDB(t, adminURL)
			migrateTempDB(t, dsn)
			execOnDB(t, dsn, tc.sql)

			store, err := postgres.New(ctx, newTestConfig(dsn))
			if err != nil {
				t.Fatalf("postgres.New failed: %v", err)
			}
			defer store.Close()

			err = store.VerifySchema(ctx)
			if !errors.Is(err, postgres.ErrSchemaIncompatible) || postgres.ReasonOf(err) != postgres.ReasonSchemaIncompatible {
				t.Fatalf("VerifySchema = (%v, reason=%q), want schema_incompatible", err, postgres.ReasonOf(err))
			}
			if err := store.CheckReadiness(ctx); postgres.ReasonOf(err) != postgres.ReasonSchemaIncompatible {
				t.Fatalf("CheckReadiness reason = %q, want schema_incompatible", postgres.ReasonOf(err))
			}
		})
	}
}

func TestDB011_DB012_ConnectionInterruptionAndRecovery(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	targetAddr := u.Host
	if u.Port() == "" {
		targetAddr = net.JoinHostPort(u.Hostname(), "5432")
	}

	proxy := newTCPFaultProxy(t, targetAddr)
	proxiedDSN := withHostPortInURL(t, dsn, proxy.Addr())

	cfg := newTestConfig(proxiedDSN)
	cfg.MaxConns = 4
	cfg.ConnectTimeout = 300 * time.Millisecond
	cfg.HealthTimeout = 300 * time.Millisecond
	cfg.QueryTimeout = 1 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	for cycle := 1; cycle <= 2; cycle++ {
		if err := store.CheckReadiness(ctx); err != nil {
			t.Fatalf("cycle %d initial CheckReadiness failed: %v", cycle, err)
		}

		// DB-011: Cut all active proxy sockets and stop accepting new TCP connections.
		proxy.Break()

		err := store.CheckReadiness(ctx)
		if err == nil {
			t.Fatalf("cycle %d expected CheckReadiness to fail during connection break", cycle)
		}
		if postgres.ReasonOf(err) != postgres.ReasonDatabaseUnavailable {
			t.Fatalf("cycle %d ReasonOf = %q, want %q (err=%v)", cycle, postgres.ReasonOf(err), postgres.ReasonDatabaseUnavailable, err)
		}

		// DB-012: Resume proxy listener and verify automatic recovery without recreating Store.
		if err := proxy.Resume(); err != nil {
			t.Fatalf("cycle %d proxy.Resume failed: %v", cycle, err)
		}

		var recovered bool
		var lastErr error
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			lastErr = store.CheckReadiness(ctx)
			if lastErr == nil {
				recovered = true
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		if !recovered {
			t.Fatalf("cycle %d did not recover readiness automatically: %v", cycle, lastErr)
		}
	}
}

func TestDB013_CanceledContextStopsQueryPromptly(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	cfg.QueryTimeout = 5 * time.Second
	store, err := postgres.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	qCtx, qCancel := store.WithQueryTimeout(ctx)
	defer qCancel()

	start := time.Now()
	_, err = store.Pool().Exec(qCtx, "SELECT pg_sleep(10)")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected canceled pg_sleep query to fail")
	}
	if elapsed > 1500*time.Millisecond {
		t.Fatalf("canceled query took %s, expected prompt cancellation", elapsed)
	}
	classified := postgres.ClassifyError("query", err)
	if postgres.ReasonOf(classified) != postgres.ReasonDatabaseUnavailable {
		t.Fatalf("ReasonOf = %q, want %q (err=%v)", postgres.ReasonOf(classified), postgres.ReasonDatabaseUnavailable, err)
	}

	if err := store.Ping(context.Background()); err != nil {
		t.Fatalf("pool failed to recover after canceled query: %v", err)
	}
}

func TestDB014_QueryTimeoutBoundsSlowQuery(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	cfg.MinConns = 2
	cfg.QueryTimeout = 150 * time.Millisecond
	cfg.HealthTimeout = 150 * time.Millisecond

	store, err := postgres.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	// Ensure MinConns=2 are warmed so post-timeout Ping does not race a cold Windows PG backend spawn against a 150ms HealthTimeout.
	warmDeadline := time.Now().Add(3 * time.Second)
	for store.Stats().IdleConns < 2 && time.Now().Before(warmDeadline) {
		time.Sleep(20 * time.Millisecond)
	}

	qCtx, cancel := store.WithQueryTimeout(context.Background())
	defer cancel()

	start := time.Now()
	_, err = store.Pool().Exec(qCtx, "SELECT pg_sleep(5)")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected slow query to time out")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("timed out query took %s, want bounded near 150ms", elapsed)
	}

	classified := postgres.ClassifyError("query", err)
	if !errors.Is(classified, postgres.ErrDatabaseTimeout) || postgres.ReasonOf(classified) != postgres.ReasonDatabaseTimeout {
		t.Fatalf("got (%v, reason=%q), want database_timeout", classified, postgres.ReasonOf(classified))
	}

	if err := store.Ping(context.Background()); err != nil {
		t.Fatalf("pool failed after query timeout: %v", err)
	}
}

func TestDB015_PoolExhaustionAndRecovery(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	cfg.MaxConns = 2
	cfg.MinConns = 0
	cfg.QueryTimeout = 150 * time.Millisecond
	cfg.HealthTimeout = 100 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	tx1, err := store.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx1: %v", err)
	}
	defer func() { _ = tx1.Rollback(context.Background()) }()

	tx2, err := store.Pool().Begin(ctx)
	if err != nil {
		t.Fatalf("Begin tx2: %v", err)
	}
	defer func() { _ = tx2.Rollback(context.Background()) }()

	if st := store.Stats(); st.AcquiredConns != 2 || st.TotalConns != 2 {
		t.Fatalf("stats while 2 tx held = (acquired=%d, total=%d), want (2, 2)", st.AcquiredConns, st.TotalConns)
	}

	waitCtx, waitCancel := store.WithQueryTimeout(ctx)
	defer waitCancel()
	start := time.Now()
	_, err = store.Pool().Acquire(waitCtx)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected concurrent Acquire to fail while MaxConns=2 are held")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("pool exhaustion wait took %s, expected bounded ~150ms", elapsed)
	}
	classified := postgres.ClassifyError("acquire", err)
	if postgres.ReasonOf(classified) != postgres.ReasonDatabaseTimeout {
		t.Fatalf("ReasonOf = %q, want %q (err=%v)", postgres.ReasonOf(classified), postgres.ReasonDatabaseTimeout, err)
	}

	if err := tx1.Rollback(ctx); err != nil {
		t.Fatalf("Rollback tx1: %v", err)
	}
	if err := tx2.Rollback(ctx); err != nil {
		t.Fatalf("Rollback tx2: %v", err)
	}

	if err := store.Ping(ctx); err != nil {
		t.Fatalf("Ping after releasing held transactions failed: %v", err)
	}
	st := store.Stats()
	if st.TotalConns > 2 || st.AcquiredConns != 0 {
		t.Fatalf("post-recovery stats = (total=%d, acquired=%d), want total<=2 and acquired==0", st.TotalConns, st.AcquiredConns)
	}
}

func TestDB016_PoolSizeBoundsInPgStatActivity(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	const maxConns = 4
	const workers = 24

	cfg := newTestConfig(dsn)
	cfg.MaxConns = maxConns
	cfg.MinConns = 0
	cfg.QueryTimeout = 10 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	adminConn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("connectAdmin: %v", err)
	}
	defer adminConn.Close(context.Background())

	var maxObserved atomic.Int64
	stopMonitor := make(chan struct{})
	monitorDone := make(chan struct{})
	go func() {
		defer close(monitorDone)
		for {
			select {
			case <-stopMonitor:
				return
			default:
			}
			var cnt int64
			if err := adminConn.QueryRow(ctx, `
				SELECT count(*)
				FROM pg_stat_activity
				WHERE datname = $1 AND application_name = 'flowcore'
			`, dbName).Scan(&cnt); err == nil {
				for {
					prev := maxObserved.Load()
					if cnt <= prev || maxObserved.CompareAndSwap(prev, cnt) {
						break
					}
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			qCtx, qCancel := store.WithQueryTimeout(ctx)
			defer qCancel()
			var ok int
			if err := store.Pool().QueryRow(qCtx, "SELECT 1 FROM pg_sleep(0.05)").Scan(&ok); err != nil {
				errCh <- err
			}
		}()
	}
	wg.Wait()
	close(stopMonitor)
	<-monitorDone
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent query failed: %v", err)
	}

	if st := store.Stats(); st.TotalConns > maxConns {
		t.Fatalf("store.Stats().TotalConns = %d, want <= %d", st.TotalConns, maxConns)
	}
	observed := maxObserved.Load()
	if observed < 1 || observed > maxConns {
		t.Fatalf("pg_stat_activity max observed connections = %d, want [1..%d]", observed, maxConns)
	}
}

func TestDB017_RestrictedRuntimeRolePermissionDenied(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	roleName := fmt.Sprintf("flowcore_restricted_%d_%d", time.Now().UnixNano(), itSeq.Add(1))
	const rolePass = "restricted_secret_pw_017"
	roleIdent := pgx.Identifier{roleName}.Sanitize()
	dbIdent := pgx.Identifier{dbName}.Sanitize()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	adminConn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("connectAdmin: %v", err)
	}
	defer adminConn.Close(context.Background())

	if _, err := adminConn.Exec(ctx, fmt.Sprintf("CREATE ROLE %s NOSUPERUSER NOCREATEDB NOCREATEROLE LOGIN PASSWORD '%s'", roleIdent, rolePass)); err != nil {
		t.Fatalf("CREATE ROLE: %v", err)
	}
	if _, err := adminConn.Exec(ctx, fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", dbIdent, roleIdent)); err != nil {
		t.Fatalf("GRANT CONNECT: %v", err)
	}

	t.Cleanup(func() {
		cleanCtx, cleanCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cleanCancel()
		c, err := connectAdmin(cleanCtx, dsn)
		if err == nil {
			_, _ = c.Exec(cleanCtx, fmt.Sprintf("DROP OWNED BY %s", roleIdent))
			_ = c.Close(context.Background())
		}
		ac, err := connectAdmin(cleanCtx, adminURL)
		if err == nil {
			_, _ = ac.Exec(cleanCtx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1`, roleName)
			_, _ = ac.Exec(cleanCtx, fmt.Sprintf("DROP OWNED BY %s", roleIdent))
			_, _ = ac.Exec(cleanCtx, fmt.Sprintf("DROP ROLE IF EXISTS %s", roleIdent))
			_ = ac.Close(context.Background())
		}
	})

	execOnDB(t, dsn, "REVOKE ALL ON SCHEMA flowcore FROM PUBLIC; REVOKE ALL ON ALL TABLES IN SCHEMA flowcore FROM PUBLIC;")

	restrictedDSN := withUserInURL(t, dsn, roleName, rolePass)
	store, err := postgres.New(ctx, newTestConfig(restrictedDSN))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	err = store.VerifySchema(ctx)
	if !errors.Is(err, postgres.ErrPermissionDenied) || postgres.ReasonOf(err) != postgres.ReasonPermissionDenied {
		t.Fatalf("VerifySchema = (%v, reason=%q), want database_permission_denied", err, postgres.ReasonOf(err))
	}
	if err := store.CheckReadiness(ctx); postgres.ReasonOf(err) != postgres.ReasonPermissionDenied {
		t.Fatalf("CheckReadiness reason = %q, want database_permission_denied", postgres.ReasonOf(err))
	}

	qCtx, qCancel := store.WithQueryTimeout(ctx)
	defer qCancel()
	var cnt int64
	qErr := store.Pool().QueryRow(qCtx, "SELECT count(*) FROM flowcore.jobs").Scan(&cnt)
	if qErr == nil {
		t.Fatal("expected restricted role direct SELECT on flowcore.jobs to fail")
	}
	var pgErr *pgconn.PgError
	if !errors.As(qErr, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("expected SQLSTATE 42501, got %v", qErr)
	}
	classified := postgres.ClassifyError("query", qErr)
	if postgres.ReasonOf(classified) != postgres.ReasonPermissionDenied || postgres.SQLState(classified) != "42501" {
		t.Fatalf("classified = (%v, reason=%q, sqlstate=%q), want database_permission_denied / 42501", classified, postgres.ReasonOf(classified), postgres.SQLState(classified))
	}
}

func TestDB022_MigrationsApplyAndStoreVerifySchemaConsistency(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, newTestConfig(dsn))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	// Store must NEVER auto-create schema on an empty database.
	if err := store.VerifySchema(ctx); !errors.Is(err, postgres.ErrSchemaMissing) {
		t.Fatalf("VerifySchema on empty DB = %v, want ErrSchemaMissing", err)
	}

	var schemaExists bool
	if err := store.Pool().QueryRow(ctx, `SELECT to_regnamespace('flowcore') IS NOT NULL`).Scan(&schemaExists); err != nil {
		t.Fatalf("check namespace: %v", err)
	}
	if schemaExists {
		t.Fatal("Store created flowcore schema automatically; expected read-only verification")
	}

	// Apply embedded migrations and confirm Store.VerifySchema / CheckReadiness pass.
	migrateTempDB(t, dsn)

	if err := store.VerifySchema(ctx); err != nil {
		t.Fatalf("VerifySchema after migrations.Apply failed: %v", err)
	}
	if err := store.CheckReadiness(ctx); err != nil {
		t.Fatalf("CheckReadiness after migrations.Apply failed: %v", err)
	}

	// Confirm the ledger version count matches migrations.Expected().
	expected, err := migrations.Expected()
	if err != nil {
		t.Fatalf("migrations.Expected: %v", err)
	}
	gotCount := queryCount(t, dsn, "SELECT count(*) FROM flowcore.schema_migrations")
	if gotCount != int64(len(expected)) {
		t.Fatalf("schema_migrations count = %s, want %d", strconv.FormatInt(gotCount, 10), len(expected))
	}
}

func BenchmarkSection27StoreBaseline(b *testing.B) {
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		b.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required")
	}
	adminURL := strings.TrimSpace(os.Getenv("FLOWCORE_DATABASE_URL"))
	if adminURL == "" {
		b.Fatal("FLOWCORE_DATABASE_URL is required")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	conn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		b.Fatalf("connect admin db: %v", err)
	}
	dbName := fmt.Sprintf("flowcore_bench_%d_%d", time.Now().UnixNano(), itSeq.Add(1))
	ident := pgx.Identifier{dbName}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+ident); err != nil {
		_ = conn.Close(context.Background())
		b.Fatalf("CREATE DATABASE: %v", err)
	}
	_ = conn.Close(context.Background())

	b.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer dropCancel()
		c, err := connectAdmin(dropCtx, adminURL)
		if err != nil {
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(dropCtx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1 AND pid <> pg_backend_pid()`, dbName)
		_, _ = c.Exec(dropCtx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)")
	})

	u, err := url.Parse(adminURL)
	if err != nil {
		b.Fatalf("parse admin url: %v", err)
	}
	u.Path = "/" + dbName
	dsn := u.String()

	if _, err := exec.LookPath("psql"); err != nil && runtime.GOOS == "windows" {
		candidate := `C:\Program Files\PostgreSQL\18\bin`
		if _, statErr := os.Stat(filepath.Join(candidate, "psql.exe")); statErr == nil {
			b.Setenv("PATH", candidate+string(os.PathListSeparator)+os.Getenv("PATH"))
		}
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	user := "flowcore"
	pass := ""
	if u.User != nil {
		if u.User.Username() != "" {
			user = u.User.Username()
		}
		pass, _ = u.User.Password()
	}
	b.Setenv("PGHOST", u.Hostname())
	b.Setenv("PGPORT", port)
	b.Setenv("PGUSER", user)
	b.Setenv("PGPASSWORD", pass)
	b.Setenv("PGDATABASE", dbName)
	var migOut bytes.Buffer
	if err := migrations.Apply(ctx, &migOut, &migOut); err != nil {
		b.Fatalf("migrations.Apply: %v\n%s", err, migOut.String())
	}

	cfg := config.DefaultDatabaseConfig(dsn)
	cfg.MaxConns = 10
	cfg.MinConns = 0
	cfg.ConnectTimeout = 2 * time.Second
	cfg.QueryTimeout = 5 * time.Second
	cfg.HealthTimeout = 2 * time.Second

	reportPercentiles := func(b *testing.B, samples []time.Duration) {
		if len(samples) == 0 {
			return
		}
		slices.Sort(samples)
		p50 := samples[(len(samples)-1)*50/100]
		p95 := samples[(len(samples)-1)*95/100]
		b.ReportMetric(float64(p50.Microseconds())/1000.0, "p50_ms")
		b.ReportMetric(float64(p95.Microseconds())/1000.0, "p95_ms")
	}

	b.Run("conn_establish", func(b *testing.B) {
		samples := make([]time.Duration, 0, b.N)
		for i := 0; i < b.N; i++ {
			start := time.Now()
			st, err := postgres.New(ctx, cfg)
			if err != nil {
				b.Fatalf("New: %v", err)
			}
			if err := st.Ping(ctx); err != nil {
				st.Close()
				b.Fatalf("Ping: %v", err)
			}
			samples = append(samples, time.Since(start))
			st.Close()
		}
		reportPercentiles(b, samples)
	})

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		b.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()
	if err := store.CheckReadiness(ctx); err != nil {
		b.Fatalf("warmup CheckReadiness: %v", err)
	}

	b.Run("readiness_check", func(b *testing.B) {
		samples := make([]time.Duration, 0, b.N)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			start := time.Now()
			if err := store.CheckReadiness(ctx); err != nil {
				b.Fatalf("CheckReadiness: %v", err)
			}
			samples = append(samples, time.Since(start))
		}
		b.StopTimer()
		reportPercentiles(b, samples)
	})

	b.Run("pool_acquire_release", func(b *testing.B) {
		samples := make([]time.Duration, 0, b.N)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			start := time.Now()
			c, err := store.Pool().Acquire(ctx)
			if err != nil {
				b.Fatalf("Acquire: %v", err)
			}
			c.Release()
			samples = append(samples, time.Since(start))
		}
		b.StopTimer()
		reportPercentiles(b, samples)
	})
}
