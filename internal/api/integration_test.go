//go:build integration

package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/api"
	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
)

var apiITSeq atomic.Uint64

func requireAPIIntegrationEnv(t *testing.T) string {
	t.Helper()
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		t.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required for API integration tests")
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

func withDatabase(t *testing.T, baseURL, dbName string) string {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse base database url: %v", err)
	}
	u.Path = "/" + dbName
	return u.String()
}

func withUser(t *testing.T, baseURL, user, pass string) string {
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

func withQueryParam(t *testing.T, baseURL, key, value string) string {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse url: %v", err)
	}
	q := u.Query()
	q.Set(key, value)
	u.RawQuery = q.Encode()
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

	seq := apiITSeq.Add(1)
	dbName := fmt.Sprintf("flowcore_api_it_%d_%d", time.Now().UnixNano(), seq)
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

	return dbName, withDatabase(t, adminURL, dbName)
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

func newTestConfig(dsn string) config.DatabaseConfig {
	cfg := config.DefaultDatabaseConfig(dsn)
	cfg.ConnectTimeout = 2 * time.Second
	cfg.QueryTimeout = 3 * time.Second
	cfg.HealthTimeout = 1 * time.Second
	return cfg
}

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func getHealth(t *testing.T, client *http.Client, url string) (int, http.Header, map[string]string, string) {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body %s: %v", url, err)
	}
	var decoded map[string]string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("decode JSON from %s (%q): %v", url, raw, err)
	}
	if got := resp.Header.Get("Cache-Control"); got != "no-store" {
		t.Fatalf("GET %s Cache-Control = %q, want no-store", url, got)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("GET %s Content-Type = %q, want application/json", url, got)
	}
	return resp.StatusCode, resp.Header, decoded, string(raw)
}

func TestDB007_HTTPHealthLiveAndReadyOnMigratedDB(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	store, err := postgres.New(context.Background(), newTestConfig(dsn))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	var logs syncLogBuffer
	srv := httptest.NewServer(api.NewHandler(store, slog.New(slog.NewJSONHandler(&logs, nil))))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}

	code, _, body, raw := getHealth(t, client, srv.URL+"/health/live")
	if code != http.StatusOK || body["status"] != "alive" {
		t.Fatalf("/health/live = %d %s, want 200 alive", code, raw)
	}
	if _, hasReason := body["reason"]; hasReason {
		t.Fatalf("/health/live unexpectedly included reason: %s", raw)
	}

	code, _, body, raw = getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusOK || body["status"] != "ready" {
		t.Fatalf("/health/ready = %d %s, want 200 ready", code, raw)
	}
	if _, hasReason := body["reason"]; hasReason {
		t.Fatalf("/health/ready unexpectedly included reason: %s", raw)
	}
}

func TestDB008_HTTPHealthReadySchemaMissingOnUnmigratedDB(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)

	store, err := postgres.New(context.Background(), newTestConfig(dsn))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	srv := httptest.NewServer(api.NewHandler(store, slog.New(slog.NewJSONHandler(io.Discard, nil))))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}

	code, _, body, raw := getHealth(t, client, srv.URL+"/health/live")
	if code != http.StatusOK || body["status"] != "alive" {
		t.Fatalf("/health/live = %d %s, want 200 alive", code, raw)
	}

	code, _, body, raw = getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonSchemaMissing {
		t.Fatalf("/health/ready = %d %s, want 503 schema_missing", code, raw)
	}
}

func TestDB017_HTTPHealthReadyPermissionDeniedOnRestrictedRole(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	roleName := fmt.Sprintf("flowcore_api_restricted_%d_%d", time.Now().UnixNano(), apiITSeq.Add(1))
	const rolePass = "restricted_api_secret_017"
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

	store, err := postgres.New(ctx, newTestConfig(withUser(t, dsn, roleName, rolePass)))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	srv := httptest.NewServer(api.NewHandler(store, slog.New(slog.NewJSONHandler(io.Discard, nil))))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	code, _, body, raw := getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonPermissionDenied {
		t.Fatalf("/health/ready = %d %s, want 503 database_permission_denied", code, raw)
	}
}

func TestDB018_HTTPHealthReadySchemaIncompatibleAndNoSecretLeakage(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	expected, err := migrations.Expected()
	if err != nil {
		t.Fatalf("migrations.Expected: %v", err)
	}
	execOnDB(t, dsn, fmt.Sprintf("UPDATE flowcore.schema_migrations SET checksum = repeat('f', 64) WHERE version = %d", expected[0].Version))

	roleName := fmt.Sprintf("flowcore_api_ro_%d_%d", time.Now().UnixNano(), apiITSeq.Add(1))
	const secretPass = "secret_api_pass_018"
	const secretToken = "tok_secret_api_018"
	roleIdent := pgx.Identifier{roleName}.Sanitize()
	dbIdent := pgx.Identifier{dbName}.Sanitize()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	adminConn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("connectAdmin: %v", err)
	}
	defer adminConn.Close(context.Background())

	if _, err := adminConn.Exec(ctx, fmt.Sprintf("CREATE ROLE %s NOSUPERUSER LOGIN PASSWORD '%s'", roleIdent, secretPass)); err != nil {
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

	execOnDB(t, dsn, fmt.Sprintf("GRANT USAGE ON SCHEMA flowcore TO %s", roleIdent))
	execOnDB(t, dsn, fmt.Sprintf("GRANT SELECT ON flowcore.schema_migrations TO %s", roleIdent))
	execOnDB(t, dsn, fmt.Sprintf("GRANT SELECT, INSERT, UPDATE ON flowcore.jobs, flowcore.tasks, flowcore.task_attempts TO %s", roleIdent))

	secretDSN := withQueryParam(t, withUser(t, dsn, roleName, secretPass), "application_name", secretToken)
	store, err := postgres.New(ctx, newTestConfig(secretDSN))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	var logs syncLogBuffer
	srv := httptest.NewServer(api.NewHandler(store, slog.New(slog.NewJSONHandler(&logs, nil))))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	code, _, body, raw := getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonSchemaIncompatible {
		t.Fatalf("/health/ready = %d %s, want 503 schema_incompatible", code, raw)
	}

	combined := raw + "\n" + logs.String()
	for _, sensitive := range []string{
		roleName,
		secretPass,
		secretToken,
		"postgres://",
		"postgresql://",
		"SELECT",
		"schema_migrations",
		"checksum",
	} {
		if strings.Contains(combined, sensitive) {
			t.Fatalf("HTTP response or logs leaked sensitive substring %q:\n%s", sensitive, combined)
		}
	}
}

func TestDB019_HTTPShutdownFlipsReadyWhileLiveStays200(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	store, err := postgres.New(context.Background(), newTestConfig(dsn))
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	srv := httptest.NewServer(api.NewHandler(store, slog.New(slog.NewJSONHandler(io.Discard, nil))))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}
	code, _, body, raw := getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusOK || body["status"] != "ready" {
		t.Fatalf("before shutdown /health/ready = %d %s, want 200 ready", code, raw)
	}

	store.MarkShuttingDown()

	code, _, body, raw = getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusServiceUnavailable || body["status"] != "not_ready" || body["reason"] != postgres.ReasonShuttingDown {
		t.Fatalf("during shutdown /health/ready = %d %s, want 503 shutting_down", code, raw)
	}

	code, _, body, raw = getHealth(t, client, srv.URL+"/health/live")
	if code != http.StatusOK || body["status"] != "alive" {
		t.Fatalf("during shutdown /health/live = %d %s, want 200 alive", code, raw)
	}
}

func TestDB023_HTTPConcurrentHealthReadyBoundedConnections(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	const maxConns = 5
	const totalReqs = 50

	cfg := newTestConfig(dsn)
	cfg.MaxConns = maxConns
	cfg.MinConns = 0

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	defer store.Close()

	srv := httptest.NewServer(api.NewHandler(store, slog.New(slog.NewJSONHandler(io.Discard, nil))))
	defer srv.Close()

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
			time.Sleep(5 * time.Millisecond)
		}
	}()

	client := &http.Client{Timeout: 5 * time.Second}
	var wg sync.WaitGroup
	errCh := make(chan error, totalReqs)
	for i := 0; i < totalReqs; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := client.Get(srv.URL + "/health/ready")
			if err != nil {
				errCh <- err
				return
			}
			defer resp.Body.Close()
			raw, _ := io.ReadAll(resp.Body)
			var body map[string]string
			if err := json.Unmarshal(raw, &body); err != nil {
				errCh <- fmt.Errorf("decode %q: %w", raw, err)
				return
			}
			if resp.StatusCode != http.StatusOK || body["status"] != "ready" {
				errCh <- fmt.Errorf("got %d %s, want 200 ready", resp.StatusCode, raw)
			}
		}()
	}
	wg.Wait()
	close(stopMonitor)
	<-monitorDone
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent /health/ready failed: %v", err)
	}

	if st := store.Stats(); st.TotalConns > maxConns {
		t.Fatalf("store.Stats().TotalConns = %d, want <= %d", st.TotalConns, maxConns)
	}
	if observed := maxObserved.Load(); observed > maxConns {
		t.Fatalf("pg_stat_activity max observed connections = %d, want <= %d", observed, maxConns)
	}
}
