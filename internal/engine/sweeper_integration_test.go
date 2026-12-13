//go:build integration

package engine_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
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

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/engine"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
)

var engineITSeq atomic.Uint64

func requireEnv(t *testing.T) string {
	t.Helper()
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		t.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required for engine integration tests")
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

// migratedDB creates a temporary database, applies migrations and returns its DSN.
func migratedDB(t *testing.T) string {
	t.Helper()
	adminURL := requireEnv(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect admin db: %v", err)
	}
	defer conn.Close(context.Background())
	name := fmt.Sprintf("flowcore_engine_it_%d_%d", time.Now().UnixNano(), engineITSeq.Add(1))
	ident := pgx.Identifier{name}.Sanitize()
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+ident); err != nil {
		t.Fatalf("CREATE DATABASE: %v", err)
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(context.Background(), adminURL)
		if err != nil {
			t.Errorf("cleanup connect: %v", err)
			return
		}
		defer c.Close(context.Background())
		if _, err := c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)"); err != nil {
			t.Errorf("cleanup drop: %v", err)
		}
	})
	u, _ := url.Parse(adminURL)
	u.Path = "/" + name
	dsn := u.String()

	if _, err := exec.LookPath("psql"); err != nil {
		candidate := `C:\Program Files\PostgreSQL\18\bin`
		if runtime.GOOS == "windows" {
			if _, err := os.Stat(filepath.Join(candidate, "psql.exe")); err == nil {
				t.Setenv("PATH", candidate+string(os.PathListSeparator)+os.Getenv("PATH"))
			}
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
	return dsn
}

func openStore(t *testing.T, dsn string) *postgres.Store {
	t.Helper()
	cfg := config.DefaultDatabaseConfig(dsn)
	cfg.ConnectTimeout = 2 * time.Second
	cfg.QueryTimeout = 10 * time.Second
	cfg.HealthTimeout = time.Second
	s, err := postgres.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// leaseAndExpire creates n synthetic tasks, leases them all for 50ms and
// waits until the leases are past expiry.
func leaseAndExpire(t *testing.T, s *postgres.Store, n int) []domain.ClaimedTask {
	t.Helper()
	ctx := context.Background()
	tasks := make([]domain.RawTaskInput, n)
	for i := range tasks {
		maxAtt := int32(3)
		tasks[i] = domain.RawTaskInput{Type: "synthetic", Payload: []byte(fmt.Sprintf(`{"seq":%d}`, i)), MaxAttempts: &maxAtt}
	}
	sub, err := domain.NormalizeAndValidateSubmission(domain.RawJobSubmission{IdempotencyKey: "engine-" + t.Name(), Tasks: tasks}, config.DefaultLimitsConfig())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateJob(ctx, sub); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	var claimed []domain.ClaimedTask
	for len(claimed) < n {
		got, err := s.ClaimTasks(ctx, postgres.ClaimParams{WorkerID: "w", TaskTypes: []string{"synthetic"}, MaxTasks: 32, LeaseDuration: 50 * time.Millisecond})
		if err != nil {
			t.Fatalf("ClaimTasks: %v", err)
		}
		if len(got) == 0 {
			t.Fatalf("claimed %d of %d tasks", len(claimed), n)
		}
		claimed = append(claimed, got...)
	}
	time.Sleep(200 * time.Millisecond)
	return claimed
}

func count(t *testing.T, dsn, q string) int {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	var n int
	if err := conn.QueryRow(context.Background(), q).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func sweepCfg(interval time.Duration, batch int) config.ExecutionConfig {
	cfg := config.DefaultExecutionConfig()
	cfg.SweepInterval = interval
	cfg.SweepBatch = batch
	cfg.BackoffBase = 10 * time.Millisecond
	cfg.BackoffCap = 20 * time.Millisecond
	return cfg
}

// The running loop recovers every expired lease, across several batches per tick.
func TestPhase04SweeperLoopRecoversExpiredLeases(t *testing.T) {
	dsn := migratedDB(t)
	s := openStore(t, dsn)
	claimed := leaseAndExpire(t, s, 7)

	var logs syncBuf
	sw := engine.NewSweeper(s, sweepCfg(config.MinSweepInterval, 3), nil, slog.New(slog.NewJSONHandler(&logs, nil)))
	sw.Start(context.Background())
	deadline := time.Now().Add(10 * time.Second)
	for count(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'running'`) > 0 {
		if time.Now().After(deadline) {
			t.Fatalf("leases not recovered in time; logs:\n%s", logs.String())
		}
		time.Sleep(50 * time.Millisecond)
	}
	sw.Stop()

	if got := count(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'lease_expired' AND error_code = 'lease_expired'`); got != len(claimed) {
		t.Fatalf("lease_expired attempts = %d, want %d", got, len(claimed))
	}
	if got := count(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'retry_wait' AND lease_token IS NULL`); got != len(claimed) {
		t.Fatalf("retry_wait tasks = %d, want %d", got, len(claimed))
	}
	if strings.Contains(logs.String(), "lease sweep failed") {
		t.Fatalf("unexpected sweep failure:\n%s", logs.String())
	}
	// A late ack from the original worker is fenced off.
	if _, err := s.CompleteTask(context.Background(), claimed[0].TaskID, claimed[0].LeaseToken, nil, nil); err == nil {
		t.Fatal("late ack after sweep succeeded; want lease_lost")
	}
}

// Two servers (separate pools) sweeping the same expired leases at once
// recover each task exactly once.
func TestPhase04TwoSweepersRaceWithoutDoubleRecovery(t *testing.T) {
	const n = 300
	dsn := migratedDB(t)
	seed := openStore(t, dsn)
	leaseAndExpire(t, seed, n)

	var logs syncBuf
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	var total atomic.Int64
	var per [2]atomic.Int64
	var wg sync.WaitGroup
	// Both sweepers enter their first sweep transaction together, so their
	// first batches overlap and each must recover a disjoint set.
	var first sync.WaitGroup
	first.Add(2)
	for i := range per {
		st := &barrierStore{inner: openStore(t, dsn), first: &first}
		sw := engine.NewSweeper(st, sweepCfg(time.Second, 7), nil, log)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				got := int64(sw.SweepOnce(context.Background()))
				per[i].Add(got)
				if total.Add(got) >= n {
					return
				}
			}
		}()
	}
	wg.Wait()

	if got := total.Load(); got != n {
		t.Fatalf("recovered %d, want exactly %d", got, n)
	}
	if per[0].Load() == 0 || per[1].Load() == 0 {
		t.Fatalf("per-sweeper recovered = %d, %d; want both to take part", per[0].Load(), per[1].Load())
	}
	if got := count(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'lease_expired'`); got != n {
		t.Fatalf("lease_expired attempts = %d, want %d", got, n)
	}
	if got := count(t, dsn, `SELECT count(*) FROM (SELECT task_id FROM flowcore.task_attempts GROUP BY task_id HAVING count(*) <> 1) x`); got != 0 {
		t.Fatalf("%d tasks have other than one attempt", got)
	}
	if got := count(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status <> 'retry_wait'`); got != 0 {
		t.Fatalf("%d tasks not in retry_wait", got)
	}
	if strings.Contains(logs.String(), "lease sweep failed") {
		t.Fatalf("sweep failed during race (deadlock or error):\n%s", logs.String())
	}
}

// barrierStore holds each sweeper's first call until both have arrived.
type barrierStore struct {
	inner *postgres.Store
	first *sync.WaitGroup
	once  sync.Once
}

func (b *barrierStore) SweepExpiredLeases(ctx context.Context, batch int, backoff postgres.BackoffFunc) (int, error) {
	b.once.Do(func() { b.first.Done(); b.first.Wait() })
	return b.inner.SweepExpiredLeases(ctx, batch, backoff)
}
