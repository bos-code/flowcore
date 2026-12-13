//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/api"
	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/engine"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/bos-code/flowcore/internal/testkit/effects"
	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
)

const itToken = "worker-integration-token-0123456789abcdef"

func adminURL(t *testing.T) string {
	t.Helper()
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		t.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required for worker integration tests")
	}
	if raw := strings.TrimSpace(os.Getenv("FLOWCORE_DATABASE_URL")); raw != "" {
		return raw
	}
	host, port, user, db := os.Getenv("PGHOST"), os.Getenv("PGPORT"), os.Getenv("PGUSER"), os.Getenv("PGDATABASE")
	if host == "" || port == "" || user == "" || db == "" {
		t.Fatal("FLOWCORE_DATABASE_URL or PGHOST/PGPORT/PGUSER/PGDATABASE must be set")
	}
	u := &url.URL{Scheme: "postgres", Host: net.JoinHostPort(host, port), Path: "/" + db, RawQuery: "sslmode=disable"}
	if pass := os.Getenv("PGPASSWORD"); pass != "" {
		u.User = url.UserPassword(user, pass)
	} else {
		u.User = url.User(user)
	}
	return u.String()
}

func migratedDB(t *testing.T) string {
	t.Helper()
	admin := adminURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("connect admin db: %v", err)
	}
	defer conn.Close(context.Background())
	name := fmt.Sprintf("flowcore_worker_it_%d", time.Now().UnixNano())
	ident := pgx.Identifier{name}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+ident); err != nil {
		t.Fatalf("CREATE DATABASE: %v", err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), admin)
		if err != nil {
			return
		}
		defer c.Close(context.Background())
		_, _ = c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)")
	})
	u, _ := url.Parse(admin)
	u.Path = "/" + name
	if _, err := exec.LookPath("psql"); err != nil && runtime.GOOS == "windows" {
		dir := `C:\Program Files\PostgreSQL\18\bin`
		if _, err := os.Stat(filepath.Join(dir, "psql.exe")); err == nil {
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
		}
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	pass, _ := u.User.Password()
	t.Setenv("PGHOST", u.Hostname())
	t.Setenv("PGPORT", port)
	t.Setenv("PGUSER", u.User.Username())
	t.Setenv("PGPASSWORD", pass)
	t.Setenv("PGDATABASE", name)
	if ssl := u.Query().Get("sslmode"); ssl != "" {
		t.Setenv("PGSSLMODE", ssl)
	}
	var buf bytes.Buffer
	if err := migrations.Apply(ctx, &buf, &buf); err != nil {
		t.Fatalf("migrations.Apply: %v\n%s", err, buf.String())
	}
	return u.String()
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// Phase 04 P5: two cmd/worker instances run every synthetic handler against
// the real API, store and sweeper.
func TestPhase04_WorkerRunsSyntheticTasksEndToEnd(t *testing.T) {
	dsn := migratedDB(t)
	dbCfg := config.DefaultDatabaseConfig(dsn)
	dbCfg.ConnectTimeout = 2 * time.Second
	dbCfg.QueryTimeout = 10 * time.Second
	dbCfg.HealthTimeout = time.Second
	store, err := postgres.New(context.Background(), dbCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	exec := config.DefaultExecutionConfig()
	exec.WorkerToken = itToken
	exec.LeaseDuration = 2 * time.Second
	exec.HeartbeatInterval = 300 * time.Millisecond
	exec.BackoffBase = 10 * time.Millisecond
	exec.BackoffCap = 50 * time.Millisecond
	exec.SweepInterval = config.MinSweepInterval
	var serverLogs, workerLogs syncBuf
	srv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store, Jobs: store, Workers: store, Execution: exec,
		Logger: slog.New(slog.NewJSONHandler(&serverLogs, nil)),
	}))
	defer srv.Close()
	sweeper := engine.NewSweeper(store, exec, nil, nil)
	sweeper.Start(context.Background())
	defer sweeper.Stop()

	type taskIn struct {
		Type        string         `json:"type"`
		Payload     map[string]int `json:"payload"`
		MaxAttempts int            `json:"max_attempts"`
	}
	var tasks []taskIn
	for range 20 {
		tasks = append(tasks, taskIn{Type: TypeEffect, Payload: map[string]int{"ms": 5}, MaxAttempts: 3})
	}
	tasks = append(tasks,
		taskIn{Type: TypeNoop, Payload: map[string]int{}, MaxAttempts: 3},
		taskIn{Type: TypeSleep, Payload: map[string]int{"ms": 700}, MaxAttempts: 3}, // outlives two heartbeats
		taskIn{Type: TypeFlaky, Payload: map[string]int{"fail_attempts": 2}, MaxAttempts: 3},
		taskIn{Type: TypePermanentFail, Payload: map[string]int{}, MaxAttempts: 3},
	)
	body, _ := json.Marshal(map[string]any{"idempotency_key": "worker-it", "tasks": tasks})
	resp, err := http.Post(srv.URL+"/v1/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var job struct {
		JobID string `json:"job_id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&job)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST /v1/jobs = %d", resp.StatusCode)
	}

	effectDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	log := slog.New(slog.NewJSONHandler(&workerLogs, nil))
	errs := make(chan error, 2)
	for _, id := range []string{"worker-a", "worker-b"} {
		env := map[string]string{
			"FLOWCORE_API_URL": srv.URL, "FLOWCORE_WORKER_TOKEN": itToken, "FLOWCORE_WORKER_ID": id,
			"FLOWCORE_WORKER_CONCURRENCY": "3", "FLOWCORE_EFFECT_DIR": effectDir, "FLOWCORE_WORKER_DRAIN_TIMEOUT": "5s",
		}
		go func() {
			errs <- run(ctx, func(k string) (string, bool) { v, ok := env[k]; return v, ok }, log)
		}()
	}

	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	q := func(sql string) int {
		var n int
		if err := conn.QueryRow(context.Background(), sql).Scan(&n); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return n
	}
	deadline := time.Now().Add(30 * time.Second)
	for q(`SELECT count(*) FROM flowcore.tasks WHERE status NOT IN ('succeeded','failed')`) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("tasks not terminal in time\nworker logs:\n%s", workerLogs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	cancel()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("worker run: %v", err)
		}
	}

	if got := q(`SELECT count(*) FROM flowcore.tasks WHERE status = 'succeeded'`); got != 23 {
		t.Fatalf("succeeded = %d, want 23", got)
	}
	if got := q(`SELECT count(*) FROM flowcore.tasks WHERE status = 'failed' AND task_type = 'synthetic.permanent_fail' AND attempt_count = 1`); got != 1 {
		t.Fatalf("permanent_fail not failed after one attempt")
	}
	if got := q(`SELECT attempt_count FROM flowcore.tasks WHERE task_type = 'synthetic.flaky'`); got != 3 {
		t.Fatalf("flaky attempt_count = %d, want 3", got)
	}
	if got := q(`SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'retryable_failure' AND error_code = 'handler_error'`); got != 2 {
		t.Fatalf("retryable attempts = %d, want 2", got)
	}
	if got := q(`SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'running'`); got != 0 {
		t.Fatalf("%d attempts still running", got)
	}
	if got := q(`SELECT count(DISTINCT worker_id) FROM flowcore.task_attempts`); got != 2 {
		t.Fatalf("distinct workers = %d, want 2", got)
	}
	if got := q(`SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'lease_expired'`); got != 0 {
		t.Fatalf("lease_expired attempts = %d, want 0 (heartbeats keep leases)", got)
	}
	st, _ := effects.Open(effectDir)
	applied, _ := st.Applied()
	if len(applied) != 20 {
		t.Fatalf("effects = %d, want 20", len(applied))
	}
	for _, l := range []string{serverLogs.String(), workerLogs.String()} {
		if strings.Contains(l, itToken) {
			t.Fatal("worker token in logs")
		}
	}
}
