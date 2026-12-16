//go:build m01

package m01

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/bos-code/flowcore/sdk/go/flowcore"
)

func TestPhase04Benchmark(t *testing.T) {
	admin := os.Getenv("FLOWCORE_DATABASE_URL")
	dsn, err := url.Parse(admin)
	if err != nil || dsn.Scheme != "postgres" && dsn.Scheme != "postgresql" ||
		(dsn.Hostname() != "127.0.0.1" && dsn.Hostname() != "::1") ||
		dsn.RawQuery != "sslmode=disable" || os.Getenv("FLOWCORE_M01_KEEP_DB") == "1" {
		t.Fatal("benchmark requires a disposable loopback PostgreSQL URL with sslmode=disable and cleanup enabled")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Minute)
	defer cancel()
	h := &harness{t: t, ctx: ctx, work: t.TempDir(), workers: map[string]*proc{}, report: &Report{}, t0: time.Now()}
	defer h.stopAll()
	h.bin = filepath.Join(h.work, "bin")
	h.build("flowcore", "migrate", "worker")
	h.createDatabase(admin)
	h.migrate()
	var version string
	if err := h.db.QueryRow(ctx, "SHOW server_version").Scan(&version); err != nil {
		t.Fatal(err)
	}
	t.Logf("postgres_server=%s", version)
	t.Setenv("FLOWCORE_DB_MAX_CONNS", "10")
	t.Setenv("FLOWCORE_DB_MIN_CONNS", "0")
	h.token = randHex(24)
	if os.Getenv("FLOWCORE_BENCH_AUX_ONLY") != "1" {
		for _, n := range []int{100, 1000, 10000} {
			for _, workers := range []int{1, 2} {
				for _, concurrency := range []int{1, 8, 32} {
					key := fmt.Sprintf("noop-%d-%d-%d", n, workers, concurrency)
					h.benchStartServer(key)
					h.benchDrain(key, n, workers, concurrency, "synthetic.noop", 0)
					h.benchStopServer()
				}
			}
		}
	}
	h.benchStartServer("heartbeat")
	h.benchDrain("heartbeat", 64, 2, 32, "synthetic.sleep", 2500)
	h.benchStopServer()
	h.benchStartServer("claim-plans")
	h.benchClaim("empty", "synthetic.empty", 0)
	h.benchSubmit("backlog", 50000, "synthetic.backlog", 0)
	if _, err := h.db.Exec(ctx, "ANALYZE flowcore.tasks"); err != nil {
		t.Fatal(err)
	}
	h.benchClaim("backlog", "synthetic.backlog", 50000)
	h.benchPlans()
	h.benchStopServer()
}

// Separate destination ports keep one case's TIME_WAIT connections from
// dominating the next case, with no OS tuning or runtime changes.
func (h *harness) benchStartServer(key string) {
	h.t0 = time.Now()
	h.addr = freeAddr(h.t)
	h.startServer("benchmark-server-" + key)
}

func (h *harness) benchStopServer() {
	h.stopProc(h.server, syscall.SIGINT, 30*time.Second)
	h.expectCleanExit(h.server)
}

// benchSubmit uses regular job submission; jobs are capped at 500 tasks.
func (h *harness) benchSubmit(key string, n int, kind string, ms int) []string {
	ids := []string{}
	for remaining, j := n, 0; remaining > 0; j++ {
		batch := min(remaining, 500)
		tasks := make([]map[string]any, batch)
		for k := range tasks {
			tasks[k] = map[string]any{"type": kind, "payload": map[string]int{"seq": j*500 + k, "ms": ms}}
		}
		body, err := json.Marshal(map[string]any{"idempotency_key": fmt.Sprintf("p7-%s-%d", key, j), "tasks": tasks})
		if err != nil {
			h.t.Fatal(err)
		}
		resp, err := apiClient.Post("http://"+h.addr+"/v1/jobs", "application/json", bytes.NewReader(body))
		if err != nil {
			h.t.Fatal(err)
		}
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			h.t.Fatal(err)
		}
		var out struct {
			JobID     string `json:"job_id"`
			TaskCount int    `json:"task_count"`
		}
		if resp.StatusCode != http.StatusCreated || json.Unmarshal(data, &out) != nil || out.TaskCount != batch || out.JobID == "" {
			h.t.Fatalf("submit %s batch %d: HTTP %d", key, j, resp.StatusCode)
		}
		ids = append(ids, out.JobID)
		remaining -= batch
	}
	return ids
}

func (h *harness) benchDrain(key string, n, workers, concurrency int, kind string, ms int) {
	logPath := filepath.Join(h.work, h.server.name+".log")
	start, err := os.Stat(logPath)
	if err != nil {
		h.t.Fatal(err)
	}
	for i := 0; i < workers; i++ {
		id := fmt.Sprintf("%s-%d", key, i)
		h.workers[id] = h.start(id, filepath.Join(h.bin, "worker"), append(os.Environ(),
			"FLOWCORE_API_URL=http://"+h.addr, "FLOWCORE_WORKER_TOKEN="+h.token,
			"FLOWCORE_WORKER_ID="+id, fmt.Sprintf("FLOWCORE_WORKER_CONCURRENCY=%d", concurrency),
			"FLOWCORE_WORKER_DRAIN_TIMEOUT=3s", "FLOWCORE_EFFECT_DIR="))
	}
	h.t0 = time.Now()
	ids := h.benchSubmit(key, n, kind, ms)
	submit := time.Since(h.t0)
	var peakRSS int64
	var peakConnections int64
	deadline := time.Now().Add(2 * time.Minute)
	for {
		count := h.terminal(ids)
		peakConnections = max(peakConnections, h.scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='flowcore'"))
		raw, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(h.server.cmd.Process.Pid)).Output()
		if err != nil {
			h.t.Fatalf("sample server RSS: %v", err)
		}
		rss, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil {
			h.t.Fatalf("parse RSS: %v", err)
		}
		peakRSS = max(peakRSS, rss)
		if count == int64(n) {
			break
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s: %d/%d tasks terminal", key, count, n)
		}
		time.Sleep(50 * time.Millisecond)
	}
	duration := time.Since(h.t0)
	var count, attempts int64
	var p50, p95, p99 float64
	err = h.db.QueryRow(h.ctx, `
  SELECT count(*),
    (SELECT coalesce(sum(attempt_count),0) FROM flowcore.tasks WHERE job_id=ANY($1::uuid[])),
    percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch from (a.finished_at-a.started_at))*1000),
    percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch from (a.finished_at-a.started_at))*1000),
    percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch from (a.finished_at-a.started_at))*1000)
  FROM flowcore.tasks t JOIN flowcore.task_attempts a ON a.task_id=t.id
  WHERE t.job_id=ANY($1::uuid[]) AND t.status='succeeded' AND a.outcome='succeeded'`, ids).
		Scan(&count, &attempts, &p50, &p95, &p99)
	if err != nil {
		h.t.Fatal(err)
	}
	for i := 0; i < workers; i++ {
		id := fmt.Sprintf("%s-%d", key, i)
		h.stopProc(h.workers[id], syscall.SIGTERM, 30*time.Second)
		h.expectCleanExit(h.workers[id])
		delete(h.workers, id)
	}
	workerRequests, hb, heartbeatMS, failedRequests := h.benchWorkerLog(logPath, start.Size())
	if count != int64(n) || attempts != int64(n) || workerRequests == 0 || failedRequests > 0 || kind == "synthetic.sleep" && hb == 0 {
		h.t.Fatalf("%s: successes=%d attempts=%d worker_requests=%d heartbeats=%d unsuccessful_worker_responses=%d", key, count, attempts, workerRequests, hb, failedRequests)
	}
	avgHB := 0.0
	if hb > 0 {
		avgHB = float64(heartbeatMS) / float64(hb)
	}
	h.t.Logf("drain case=%s tasks=%d workers=%d concurrency=%d submitted_ms=%d completed_ms=%d tasks_per_second=%.2f attempts=%d claim_ack_ms_p50=%.3f p95=%.3f p99=%.3f sampled_peak_server_rss_kib=%d sampled_peak_server_pg_sessions=%d worker_http_per_task=%.3f heartbeats=%d heartbeat_mean_server_ms=%.3f",
		key, n, workers, concurrency, submit.Milliseconds(), duration.Milliseconds(), float64(n)/duration.Seconds(), attempts, p50, p95, p99, peakRSS, peakConnections, float64(workerRequests)/float64(n), hb, avgHB)
}

// Inspect emitted worker API logs after the workers have stopped. No counting
// proxy, and therefore no extra socket or artificial TCP load in the benchmark.
func (h *harness) benchWorkerLog(path string, offset int64) (requests, heartbeats, heartbeatMS, failed int64) {
	f, err := os.Open(path)
	if err != nil {
		h.t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		h.t.Fatal(err)
	}
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		var line struct {
			Message   string `json:"msg"`
			Operation string `json:"operation"`
			Status    int    `json:"status_code"`
			Duration  int64  `json:"duration_ms"`
		}
		if err := json.Unmarshal(scanner.Bytes(), &line); err != nil {
			h.t.Fatalf("decode API benchmark log: %v", err)
		}
		if line.Message != "http worker api request" {
			continue
		}
		requests++
		if line.Status != http.StatusOK {
			failed++
		}
		if line.Operation == "heartbeat" && line.Status == http.StatusOK {
			heartbeats++
			heartbeatMS += line.Duration
		}
	}
	if err := scanner.Err(); err != nil {
		h.t.Fatal(err)
	}
	return
}

func (h *harness) benchClaim(label, kind string, initial int) {
	const samples = 30
	c, err := flowcore.NewClient("http://"+h.addr, h.token, apiClient)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, batch := range []int{1, 8, 32} {
		backlog := h.scalar("SELECT count(*) FROM flowcore.tasks WHERE task_type=$1 AND status='queued'", kind)
		vals := make([]float64, 0, samples)
		for i := 0; i < samples; i++ {
			start := time.Now()
			got, err := c.Claim(h.ctx, "bench-claim", []string{kind}, batch)
			vals = append(vals, float64(time.Since(start))/float64(time.Millisecond))
			if err != nil {
				h.t.Fatal(err)
			}
			want := 0
			if initial > 0 {
				want = batch
			}
			if len(got.Tasks) != want {
				h.t.Fatalf("claim %s batch=%d got=%d want=%d", label, batch, len(got.Tasks), want)
			}
		}
		sort.Float64s(vals)
		at := func(p float64) float64 { return vals[int(math.Ceil(float64(len(vals))*p))-1] }
		h.t.Logf("claim case=%s initial_queued=%d queued_at_case_start=%d batch=%d samples=%d http_ms_p50=%.3f p95=%.3f p99=%.3f", label, initial, backlog, batch, samples, at(.5), at(.95), at(.99))
	}
}

func (h *harness) benchPlans() {
	// Pull constants from the actual store source, so EXPLAIN cannot silently
	// drift from the statements under test. ANALYZE mutates only this scratch DB;
	// each plan is wrapped in a rolled-back transaction.
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(moduleRoot(h.t), "internal/store/postgres/execution.go"), nil, 0)
	if err != nil {
		h.t.Fatal(err)
	}
	sql := map[string]string{}
	ast.Inspect(file, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range spec.Names {
			if i >= len(spec.Values) {
				continue
			}
			if lit, ok := spec.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				v, err := strconv.Unquote(lit.Value)
				if err != nil {
					h.t.Fatal(err)
				}
				sql[name.Name] = v
			}
		}
		return true
	})
	explain := func(name string, args ...any) {
		if sql[name] == "" {
			h.t.Fatalf("store query %s missing", name)
		}
		tx, err := h.db.Begin(h.ctx)
		if err != nil {
			h.t.Fatal(err)
		}
		defer tx.Rollback(context.Background())
		rows, err := tx.Query(h.ctx, "EXPLAIN (ANALYZE, BUFFERS) "+sql[name], args...)
		if err != nil {
			h.t.Fatal(err)
		}
		defer rows.Close()
		h.t.Logf("plan %s", name)
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				h.t.Fatal(err)
			}
			h.t.Log(line)
		}
		if rows.Err() != nil {
			h.t.Fatal(rows.Err())
		}
	}
	var id, token string
	err = h.db.QueryRow(h.ctx, `SELECT id::text,lease_token::text FROM flowcore.tasks WHERE task_type='synthetic.backlog' AND status='running' LIMIT 1`).Scan(&id, &token)
	if err != nil {
		h.t.Fatal(err)
	}
	explain("claimSQL", []string{"synthetic.backlog"}, 32, "bench-explain", int64(30000))
	explain("lockTaskSQL", id)
	explain("finishAttemptSQL", id, token, "succeeded", nil, nil)
	explain("succeedTaskSQL", id, "{}")
	// Seed a bounded expiry sample only in the disposable benchmark database.
	if _, err := h.db.Exec(h.ctx, `UPDATE flowcore.tasks SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id IN (SELECT id FROM flowcore.tasks WHERE task_type='synthetic.backlog' AND status='running' LIMIT 32)`); err != nil {
		h.t.Fatal(err)
	}
	explain("selectExpiredSQL", 32)
}
