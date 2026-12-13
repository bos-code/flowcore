//go:build integration

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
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

	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

var accSeq atomic.Uint64

func requireAcceptanceEnv(t *testing.T) string {
	t.Helper()
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		t.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required for acceptance tests")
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

func withDBInURL(t *testing.T, baseURL, dbName string) string {
	t.Helper()
	u, err := url.Parse(baseURL)
	if err != nil {
		t.Fatalf("parse base database url: %v", err)
	}
	u.Path = "/" + dbName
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

func buildAcceptanceBinaries(t *testing.T) (flowcoreBin, migrateBin string) {
	t.Helper()
	dir := t.TempDir()
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	flowcoreBin = filepath.Join(dir, "flowcore"+ext)
	migrateBin = filepath.Join(dir, "migrate"+ext)

	build := func(outPath, pkg string) {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, "go", "build", "-o", outPath, pkg)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("go build %s failed: %v\n%s", pkg, err, string(out))
		}
	}

	build(flowcoreBin, ".")
	build(migrateBin, "../migrate")
	return flowcoreBin, migrateBin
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

	seq := accSeq.Add(1)
	dbName := fmt.Sprintf("flowcore_acc_it_%d_%d", time.Now().UnixNano(), seq)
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

	return dbName, withDBInURL(t, adminURL, dbName)
}

func envWithOverrides(overrides map[string]string) []string {
	envMap := make(map[string]string)
	for _, entry := range os.Environ() {
		k, v, ok := strings.Cut(entry, "=")
		if ok {
			envMap[k] = v
		}
	}
	if _, err := exec.LookPath("psql"); err != nil && runtime.GOOS == "windows" {
		candidate := `C:\Program Files\PostgreSQL\18\bin`
		if _, statErr := os.Stat(filepath.Join(candidate, "psql.exe")); statErr == nil {
			envMap["PATH"] = candidate + string(os.PathListSeparator) + envMap["PATH"]
		}
	}
	for k, v := range overrides {
		envMap[k] = v
	}
	out := make([]string, 0, len(envMap))
	for k, v := range envMap {
		out = append(out, k+"="+v)
	}
	return out
}

func pgEnvFromURL(t *testing.T, dsn string) map[string]string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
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
	m := map[string]string{
		"PGHOST":     u.Hostname(),
		"PGPORT":     port,
		"PGUSER":     user,
		"PGPASSWORD": pass,
		"PGDATABASE": strings.TrimPrefix(u.Path, "/"),
	}
	if sslmode := u.Query().Get("sslmode"); sslmode != "" {
		m["PGSSLMODE"] = sslmode
	}
	return m
}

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

func (p *tcpFaultProxy) Addr() string { return p.addr }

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

type runningServer struct {
	cmd     *exec.Cmd
	logs    *syncLogBuffer
	exited  chan struct{}
	waitErr error
}

func pollHealth(t *testing.T, client *http.Client, url string, wantCode int, wantStatus, wantReason string, timeout time.Duration, srv *runningServer) time.Duration {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	var lastCode int
	var lastBody string

	for time.Now().Before(deadline) {
		select {
		case <-srv.exited:
			t.Fatalf("flowcore process exited unexpectedly (%v) while polling %s\nlogs:\n%s", srv.waitErr, url, srv.logs.String())
		default:
		}

		resp, err := client.Get(url)
		if err == nil {
			raw, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			lastCode = resp.StatusCode
			lastBody = strings.TrimSpace(string(raw))

			var decoded map[string]string
			if json.Unmarshal(raw, &decoded) == nil &&
				resp.StatusCode == wantCode &&
				decoded["status"] == wantStatus &&
				(wantReason == "" || decoded["reason"] == wantReason) {
				return time.Since(start)
			}
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("timed out polling %s for %d (%s/%s); last=%d %s\nlogs:\n%s",
		url, wantCode, wantStatus, wantReason, lastCode, lastBody, srv.logs.String())
	return 0
}

func startCompiledServer(t *testing.T, bin string, envOverrides map[string]string) *runningServer {
	t.Helper()
	cmd := exec.Command(bin)
	cmd.Env = envWithOverrides(envOverrides)
	prepareInterruptibleProcess(cmd)

	logs := &syncLogBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs

	if err := cmd.Start(); err != nil {
		t.Fatalf("start compiled flowcore: %v", err)
	}

	srv := &runningServer{
		cmd:    cmd,
		logs:   logs,
		exited: make(chan struct{}),
	}
	go func() {
		srv.waitErr = cmd.Wait()
		close(srv.exited)
	}()

	t.Cleanup(func() {
		select {
		case <-srv.exited:
			return
		default:
		}
		_ = sendGracefulInterrupt(cmd)
		select {
		case <-srv.exited:
			return
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-srv.exited
		}
	})

	return srv
}

func TestDB005_CompiledBinaryFailsFastOnInvalidConfigWithoutLeakingSecrets(t *testing.T) {
	requireAcceptanceEnv(t)
	flowcoreBin, _ := buildAcceptanceBinaries(t)

	t.Run("empty_database_url", func(t *testing.T) {
		listenAddr := reserveLoopbackPort(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		cmd := exec.CommandContext(ctx, flowcoreBin)
		cmd.Env = envWithOverrides(map[string]string{
			"FLOWCORE_LISTEN_ADDR":  listenAddr,
			"FLOWCORE_DATABASE_URL": "",
		})
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected non-zero exit when FLOWCORE_DATABASE_URL is empty; output:\n%s", out)
		}
		if conn, dialErr := net.DialTimeout("tcp", listenAddr, 100*time.Millisecond); dialErr == nil {
			_ = conn.Close()
			t.Fatalf("expected HTTP listener %s not to bind on invalid config", listenAddr)
		}
	})

	t.Run("invalid_max_conns_with_secret", func(t *testing.T) {
		listenAddr := reserveLoopbackPort(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		const secretUser = "secret_user_005"
		const secretPass = "secret_pass_005"
		const secretTok = "tok_secret_005"
		badURL := fmt.Sprintf("postgres://%s:%s@127.0.0.1:55433/flowcore_test?sslmode=disable&token=%s", secretUser, secretPass, secretTok)

		cmd := exec.CommandContext(ctx, flowcoreBin)
		cmd.Env = envWithOverrides(map[string]string{
			"FLOWCORE_LISTEN_ADDR":  listenAddr,
			"FLOWCORE_DATABASE_URL": badURL,
			"FLOWCORE_DB_MAX_CONNS": "0",
		})
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("expected non-zero exit for FLOWCORE_DB_MAX_CONNS=0; output:\n%s", out)
		}
		assertNoSecrets(t, string(out), secretUser, secretPass, secretTok)
		if conn, dialErr := net.DialTimeout("tcp", listenAddr, 100*time.Millisecond); dialErr == nil {
			_ = conn.Close()
			t.Fatalf("expected HTTP listener %s not to bind on invalid config", listenAddr)
		}
	})
}

func TestDB006_DB020_CompiledBinaryUnreachableDBStartupAndCleanShutdown(t *testing.T) {
	requireAcceptanceEnv(t)
	flowcoreBin, _ := buildAcceptanceBinaries(t)

	closedDBAddr := reserveLoopbackPort(t)
	listenAddr := reserveLoopbackPort(t)

	const secretUser = "secret_user_006"
	const secretPass = "secret_pass_006"
	const secretTok = "tok_secret_006"

	srv := startCompiledServer(t, flowcoreBin, map[string]string{
		"FLOWCORE_LISTEN_ADDR":        listenAddr,
		"FLOWCORE_DATABASE_URL":       fmt.Sprintf("postgres://%s:%s@%s/flowcore_test?sslmode=disable&token=%s", secretUser, secretPass, closedDBAddr, secretTok),
		"FLOWCORE_DB_CONNECT_TIMEOUT": "150ms",
		"FLOWCORE_DB_HEALTH_TIMEOUT":  "150ms",
		"FLOWCORE_DB_QUERY_TIMEOUT":   "1s",
	})

	client := &http.Client{Timeout: 2 * time.Second}
	baseURL := "http://" + listenAddr

	// DB-006: /health/live = 200 alive and /health/ready = 503 database_unavailable when PG port is unreachable.
	pollHealth(t, client, baseURL+"/health/live", http.StatusOK, "alive", "", 10*time.Second, srv)
	pollHealth(t, client, baseURL+"/health/ready", http.StatusServiceUnavailable, "not_ready", postgres.ReasonDatabaseUnavailable, 10*time.Second, srv)

	// DB-020: Graceful interrupt exits 0 cleanly without hanging on unreachable DB.
	shutdownStart := time.Now()
	if err := sendGracefulInterrupt(srv.cmd); err != nil {
		t.Fatalf("sendGracefulInterrupt: %v", err)
	}
	select {
	case <-srv.exited:
		if srv.waitErr != nil {
			t.Fatalf("flowcore exited non-zero on graceful shutdown: %v\nlogs:\n%s", srv.waitErr, srv.logs.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("DB-020 timed out waiting for graceful shutdown while DB unreachable\nlogs:\n%s", srv.logs.String())
	}
	t.Logf("DB-020 clean shutdown duration with unreachable DB: %s", time.Since(shutdownStart))

	logText := srv.logs.String()
	assertNoSecrets(t, logText, secretUser, secretPass, secretTok)
	if !strings.Contains(logText, "server shutdown complete") {
		t.Fatalf("expected 'server shutdown complete' in logs:\n%s", logText)
	}
}

func TestDB010_DB012_DB019_DB021_ProcessOutageAndRestartRecovery16Step(t *testing.T) {
	adminURL := requireAcceptanceEnv(t)
	flowcoreBin, migrateBin := buildAcceptanceBinaries(t)

	// Step 2: Create isolated unmigrated temporary database.
	dbName, dsn := createTempDB(t, adminURL)

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	targetAddr := u.Host
	if u.Port() == "" {
		targetAddr = net.JoinHostPort(u.Hostname(), "5432")
	}

	// Step 3: Start restartable TCP bridge in front of real PostgreSQL.
	proxy := newTCPFaultProxy(t, targetAddr)
	proxiedDSN := withHostPortInURL(t, dsn, proxy.Addr())
	listenAddr := reserveLoopbackPort(t)

	// Step 4: Start compiled flowcore binary against unmigrated DB via proxy.
	srv := startCompiledServer(t, flowcoreBin, map[string]string{
		"FLOWCORE_LISTEN_ADDR":            listenAddr,
		"FLOWCORE_DATABASE_URL":           proxiedDSN,
		"FLOWCORE_DB_MAX_CONNS":           "10",
		"FLOWCORE_DB_MIN_CONNS":           "0",
		"FLOWCORE_DB_CONNECT_TIMEOUT":     "500ms",
		"FLOWCORE_DB_HEALTH_TIMEOUT":      "500ms",
		"FLOWCORE_DB_QUERY_TIMEOUT":       "2s",
		"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "5s",
	})

	client := &http.Client{Timeout: 3 * time.Second}
	baseURL := "http://" + listenAddr

	// Step 5: /health/live -> 200 alive.
	pollHealth(t, client, baseURL+"/health/live", http.StatusOK, "alive", "", 10*time.Second, srv)

	// Step 6 (DB-010): /health/ready -> 503 schema_missing before migrations.
	pollHealth(t, client, baseURL+"/health/ready", http.StatusServiceUnavailable, "not_ready", postgres.ReasonSchemaMissing, 10*time.Second, srv)

	// Step 7: Run compiled migrate binary against the temp DB.
	migCtx, migCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer migCancel()
	migCmd := exec.CommandContext(migCtx, migrateBin)
	migCmd.Env = envWithOverrides(pgEnvFromURL(t, dsn))
	if migOut, err := migCmd.CombinedOutput(); err != nil {
		t.Fatalf("compiled migrate binary failed: %v\n%s", err, string(migOut))
	} else {
		t.Logf("Step 7 migrate output:\n%s", strings.TrimSpace(string(migOut)))
	}

	// Step 8: /health/ready automatically transitions to 200 ready.
	pollHealth(t, client, baseURL+"/health/ready", http.StatusOK, "ready", "", 10*time.Second, srv)

	// Step 9: Verify active PostgreSQL backend connection(s) exist for tempDB & application_name='flowcore'.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	adminConn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("connectAdmin: %v", err)
	}
	defer adminConn.Close(context.Background())

	var activeCount int64
	if err := adminConn.QueryRow(ctx, `
		SELECT count(*)
		FROM pg_stat_activity
		WHERE datname = $1 AND application_name = 'flowcore'
	`, dbName).Scan(&activeCount); err != nil {
		t.Fatalf("query pg_stat_activity: %v", err)
	}
	if activeCount < 1 || activeCount > 10 {
		t.Fatalf("Step 9 active connections = %d, want [1..10]", activeCount)
	}

	// Step 10: Simulate PostgreSQL outage.
	outageStart := time.Now()
	proxy.Break()

	// Step 11: /health/ready transitions to 503 database_unavailable.
	pollHealth(t, client, baseURL+"/health/ready", http.StatusServiceUnavailable, "not_ready", postgres.ReasonDatabaseUnavailable, 10*time.Second, srv)
	outageDetectDur := time.Since(outageStart)

	// Step 12: /health/live stays 200 alive during DB outage.
	pollHealth(t, client, baseURL+"/health/live", http.StatusOK, "alive", "", 5*time.Second, srv)

	// Step 13: Restore PostgreSQL reachability.
	recoveryStart := time.Now()
	if err := proxy.Resume(); err != nil {
		t.Fatalf("Step 13 proxy.Resume: %v", err)
	}

	// Step 14 (DB-012): /health/ready automatically recovers to 200 ready without restarting flowcore.
	pollHealth(t, client, baseURL+"/health/ready", http.StatusOK, "ready", "", 10*time.Second, srv)
	recoveryDur := time.Since(recoveryStart)

	// Step 15 (DB-019 / DB-020): Graceful interrupt -> exit 0 cleanly.
	shutdownStart := time.Now()
	if err := sendGracefulInterrupt(srv.cmd); err != nil {
		t.Fatalf("Step 15 sendGracefulInterrupt: %v", err)
	}
	select {
	case <-srv.exited:
		if srv.waitErr != nil {
			t.Fatalf("Step 15 flowcore exited non-zero on graceful shutdown: %v\nlogs:\n%s", srv.waitErr, srv.logs.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("Step 15 timed out waiting for graceful shutdown\nlogs:\n%s", srv.logs.String())
	}
	shutdownDur := time.Since(shutdownStart)

	// Step 16 (DB-021): pg_stat_activity shows 0 leftover flowcore connections after shutdown.
	var leftover int64
	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := adminConn.QueryRow(ctx, `
			SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = $1 AND application_name = 'flowcore'
		`, dbName).Scan(&leftover); err != nil {
			t.Fatalf("Step 16 query pg_stat_activity: %v", err)
		}
		if leftover == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leftover != 0 {
		t.Fatalf("Step 16 DB-021: found %d leaked flowcore connections in pg_stat_activity after shutdown", leftover)
	}

	logText := srv.logs.String()
	for _, expectedLog := range []string{
		"database pool configured",
		"flowcore listening",
		"readiness state changed",
		"shutting down server",
		"server shutdown complete",
	} {
		if !strings.Contains(logText, expectedLog) {
			t.Fatalf("expected log %q in process output:\n%s", expectedLog, logText)
		}
	}

	t.Logf("16-step acceptance timings: outage_detect=%s recovery=%s shutdown=%s active_conns=%d leftover_conns=%d",
		outageDetectDur, recoveryDur, shutdownDur, activeCount, leftover)
}
