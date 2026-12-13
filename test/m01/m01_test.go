//go:build m01

// Package m01 runs the Phase 04 M01 acceptance (docs/phases/PHASE_04.md
// §12.4): compiled cmd/flowcore and two independent cmd/worker processes,
// 1,000 synthetic tasks, a SIGKILL'd worker, a SIGSTOP'd worker, a server
// restart, then reconciliation straight from SQL and the effect store.
//
// Run it with scripts/phase04-m01.sh. It needs FLOWCORE_DATABASE_URL (a role
// that can CREATE DATABASE) and psql on PATH. It never skips: missing
// configuration is a failure.
package m01

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// Run shape. Deterministic: the expected outcome of every task is known
// before the run starts.
const (
	jobsCount       = 2
	tasksPerJob     = 500
	workerConc      = 4
	effectMs        = 150
	flakyMs         = 50
	flakyFails      = 2  // flaky tasks fail attempts 1 and 2, then succeed
	retryAttempts   = 10 // effect and flaky: room for lease expiries on top of the planned failures
	permanentMaxAtt = 3

	leaseDuration = 5 * time.Second
	stopFor       = leaseDuration + 3*time.Second // SIGSTOP longer than one lease
	runTimeout    = 4 * time.Minute

	workerA = "m01-worker-a"
	workerB = "m01-worker-b"

	typeEffect    = "synthetic.effect"
	typeFlaky     = "synthetic.flaky"
	typePermanent = "synthetic.permanent_fail"
)

// kindOf decides each task's type from its index: 5% permanent, 15% flaky,
// 80% effect.
func kindOf(i int) string {
	switch i % 20 {
	case 0:
		return typePermanent
	case 1, 2, 3:
		return typeFlaky
	}
	return typeEffect
}

// Check is one reconciliation assertion as recorded in the report.
type Check struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

// Report is the reconciliation artefact.
type Report struct {
	StartedAt      time.Time         `json:"started_at"`
	FinishedAt     time.Time         `json:"finished_at"`
	DurationMs     int64             `json:"duration_ms"`
	Jobs           []string          `json:"jobs"`
	Tasks          int               `json:"tasks"`
	Expected       map[string]int    `json:"expected"`
	Observed       map[string]int64  `json:"observed"`
	AttemptsByKind map[string]int64  `json:"attempt_outcomes"`
	AttemptsWorker map[string]int64  `json:"attempts_by_worker"`
	Faults         []string          `json:"faults"`
	Checks         []Check           `json:"checks"`
	Pass           bool              `json:"pass"`
	Env            map[string]string `json:"environment"`
}

// apiClient opens a fresh connection per request. With keep-alive, the
// transport can dial a spare connection that never sends a request; the
// server then waits for it during graceful shutdown, and a CI run timed out
// that way.
var apiClient = &http.Client{
	Timeout:   15 * time.Second,
	Transport: &http.Transport{DisableKeepAlives: true},
}

type harness struct {
	t        *testing.T
	ctx      context.Context
	bin      string
	work     string
	dbURL    string
	dbName   string
	addr     string
	token    string
	marker   string
	effects  string
	server   *proc
	workers  map[string]*proc
	logFiles []string
	db       *pgx.Conn
	report   *Report
	t0       time.Time
	mu       sync.Mutex
}

type proc struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
	err  error
}

func TestM01Acceptance(t *testing.T) {
	adminURL := strings.TrimSpace(os.Getenv("FLOWCORE_DATABASE_URL"))
	if adminURL == "" {
		t.Fatal("FLOWCORE_DATABASE_URL is required (a role that can CREATE DATABASE)")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		t.Fatal("psql must be on PATH for cmd/migrate")
	}
	ctx, cancel := context.WithTimeout(context.Background(), runTimeout+2*time.Minute)
	defer cancel()

	h := &harness{t: t, ctx: ctx, work: t.TempDir(), workers: map[string]*proc{},
		report: &Report{StartedAt: time.Now().UTC(), Expected: map[string]int{}, Observed: map[string]int64{}}}
	h.t0 = time.Now()
	defer h.writeReport()
	defer h.stopAll()

	h.bin = filepath.Join(h.work, "bin")
	h.build("flowcore", "migrate", "worker")
	h.createDatabase(adminURL)
	h.migrate()

	h.token = randHex(24) // 48 bytes, above the 32-byte minimum
	h.marker = "m01-payload-" + randHex(8)
	h.effects = filepath.Join(h.work, "effects")
	if err := os.MkdirAll(h.effects, 0o755); err != nil {
		t.Fatal(err)
	}
	h.addr = freeAddr(t)

	h.startServer("server-1")
	jobs := h.submitJobs()
	h.startWorker(workerA, "a-1")
	h.startWorker(workerB, "b-1")

	// Faults, each triggered by progress so they land mid-run.
	h.waitTerminal(jobs, 150)
	h.fault("SIGKILL %s with tasks in flight, then restart it", workerA)
	h.killWorker(workerA)
	h.startWorker(workerA, "a-2")

	h.waitTerminal(jobs, 350)
	h.fault("SIGSTOP %s for %s (lease %s), then SIGCONT", workerB, stopFor, leaseDuration)
	h.signal(h.workers[workerB], syscall.SIGSTOP)
	time.Sleep(stopFor)
	h.signal(h.workers[workerB], syscall.SIGCONT)

	h.waitTerminal(jobs, 600)
	h.fault("restart cmd/flowcore (SIGINT, then start again)")
	h.stopProc(h.server, syscall.SIGINT, 30*time.Second)
	h.startServer("server-2")

	h.waitTerminal(jobs, jobsCount*tasksPerJob)
	h.fault("all %d tasks terminal after %s", jobsCount*tasksPerJob, time.Since(h.t0).Round(time.Millisecond))

	// Stop everything gracefully before reading logs.
	for _, id := range []string{workerA, workerB} {
		h.stopProc(h.workers[id], syscall.SIGTERM, 30*time.Second)
		h.expectCleanExit(h.workers[id])
	}
	h.stopProc(h.server, syscall.SIGINT, 30*time.Second)
	h.expectCleanExit(h.server)

	h.reconcile(jobs)
	for _, c := range h.report.Checks {
		if !c.Pass {
			t.Errorf("FAIL %s: %s", c.Name, c.Detail)
		} else {
			t.Logf("PASS %s: %s", c.Name, c.Detail)
		}
	}
}

// --- setup -----------------------------------------------------------------

func (h *harness) build(names ...string) {
	root := moduleRoot(h.t)
	for _, n := range names {
		cmd := exec.CommandContext(h.ctx, "go", "build", "-o", filepath.Join(h.bin, n), "./cmd/"+n)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			h.t.Fatalf("go build ./cmd/%s: %v\n%s", n, err, out)
		}
	}
}

func (h *harness) createDatabase(adminURL string) {
	conn, err := pgx.Connect(h.ctx, adminURL)
	if err != nil {
		h.t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())
	h.dbName = fmt.Sprintf("flowcore_m01_%d_%s", time.Now().Unix(), randHex(3))
	ident := pgx.Identifier{h.dbName}.Sanitize()
	if _, err := conn.Exec(h.ctx, "CREATE DATABASE "+ident); err != nil {
		h.t.Fatalf("CREATE DATABASE: %v", err)
	}
	h.t.Cleanup(func() {
		if os.Getenv("FLOWCORE_M01_KEEP_DB") == "1" {
			h.t.Logf("kept database %s", h.dbName)
			return
		}
		c, err := pgx.Connect(context.Background(), adminURL)
		if err != nil {
			h.t.Errorf("drop: connect: %v", err)
			return
		}
		defer c.Close(context.Background())
		if _, err := c.Exec(context.Background(), "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)"); err != nil {
			h.t.Errorf("DROP DATABASE: %v", err)
		}
	})
	u, err := url.Parse(adminURL)
	if err != nil {
		h.t.Fatal(err)
	}
	u.Path = "/" + h.dbName
	h.dbURL = u.String()
	if h.db, err = pgx.Connect(h.ctx, h.dbURL); err != nil {
		h.t.Fatalf("connect m01 db: %v", err)
	}
	h.t.Cleanup(func() { _ = h.db.Close(context.Background()) })
}

func (h *harness) migrate() {
	u, err := url.Parse(h.dbURL)
	if err != nil {
		h.t.Fatal(err)
	}
	pass, _ := u.User.Password()
	host, port := u.Hostname(), u.Port()
	if host == "" {
		h.t.Fatal("FLOWCORE_DATABASE_URL has no host")
	}
	if port == "" {
		port = "5432"
	}
	env := append(os.Environ(), "PGHOST="+host, "PGPORT="+port, "PGUSER="+u.User.Username(),
		"PGPASSWORD="+pass, "PGDATABASE="+h.dbName)
	// Use the URL's own sslmode so migrate connects the way the server does;
	// when the URL sets none, psql keeps its default (prefer).
	if mode := u.Query().Get("sslmode"); mode != "" {
		env = append(env, "PGSSLMODE="+mode)
	}
	cmd := exec.CommandContext(h.ctx, filepath.Join(h.bin, "migrate"))
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		h.t.Fatalf("migrate: %v\n%s", err, out)
	}
}

func (h *harness) serverEnv() []string {
	return append(os.Environ(),
		"FLOWCORE_DATABASE_URL="+h.dbURL,
		"FLOWCORE_LISTEN_ADDR="+h.addr,
		"FLOWCORE_WORKER_TOKEN="+h.token,
		"FLOWCORE_LEASE_DURATION="+leaseDuration.String(),
		"FLOWCORE_HEARTBEAT_INTERVAL=1s",
		"FLOWCORE_SWEEP_INTERVAL=500ms",
		"FLOWCORE_RETRY_BACKOFF_BASE=100ms",
		"FLOWCORE_RETRY_BACKOFF_CAP=1s",
	)
}

func (h *harness) startServer(label string) {
	h.server = h.start(label, filepath.Join(h.bin, "flowcore"), h.serverEnv())
	deadline := time.Now().Add(30 * time.Second)
	for {
		resp, err := apiClient.Get("http://" + h.addr + "/health/ready")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("%s not ready: %v", label, err)
		}
		select {
		case <-h.server.done:
			h.t.Fatalf("%s exited during startup: %v", label, h.server.err)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (h *harness) startWorker(id, label string) {
	env := append(os.Environ(),
		"FLOWCORE_API_URL=http://"+h.addr,
		"FLOWCORE_WORKER_TOKEN="+h.token,
		"FLOWCORE_WORKER_ID="+id,
		fmt.Sprintf("FLOWCORE_WORKER_CONCURRENCY=%d", workerConc),
		"FLOWCORE_WORKER_DRAIN_TIMEOUT=3s",
		"FLOWCORE_EFFECT_DIR="+h.effects,
	)
	h.workers[id] = h.start(label, filepath.Join(h.bin, "worker"), env)
}

func (h *harness) start(label, path string, env []string) *proc {
	logPath := filepath.Join(h.work, label+".log")
	f, err := os.Create(logPath)
	if err != nil {
		h.t.Fatal(err)
	}
	h.logFiles = append(h.logFiles, logPath)
	cmd := exec.Command(path)
	cmd.Env = env
	cmd.Stdout, cmd.Stderr = f, f
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start %s: %v", label, err)
	}
	p := &proc{name: label, cmd: cmd, done: make(chan struct{})}
	go func() { p.err = cmd.Wait(); f.Close(); close(p.done) }()
	h.fault("started %s (pid %d)", label, cmd.Process.Pid)
	return p
}

// --- faults ----------------------------------------------------------------

func (h *harness) fault(format string, args ...any) {
	msg := fmt.Sprintf("+%s ", time.Since(h.t0).Round(10*time.Millisecond)) + fmt.Sprintf(format, args...)
	h.mu.Lock()
	h.report.Faults = append(h.report.Faults, msg)
	h.mu.Unlock()
	h.t.Log(msg)
}

func (h *harness) signal(p *proc, s syscall.Signal) {
	if err := p.cmd.Process.Signal(s); err != nil {
		h.t.Fatalf("signal %v to %s: %v", s, p.name, err)
	}
}

func (h *harness) killWorker(id string) {
	p := h.workers[id]
	h.signal(p, syscall.SIGKILL)
	select {
	case <-p.done:
	case <-time.After(10 * time.Second):
		h.t.Fatalf("%s did not die after SIGKILL", p.name)
	}
}

func (h *harness) stopProc(p *proc, s syscall.Signal, wait time.Duration) {
	select {
	case <-p.done:
		return
	default:
	}
	h.signal(p, s)
	select {
	case <-p.done:
	case <-time.After(wait):
		_ = p.cmd.Process.Kill()
		<-p.done
		h.t.Errorf("%s did not stop within %s after %v", p.name, wait, s)
	}
}

func (h *harness) expectCleanExit(p *proc) {
	<-p.done
	if p.err != nil {
		h.t.Errorf("%s exited with %v", p.name, p.err)
	}
}

func (h *harness) stopAll() {
	procs := []*proc{h.server}
	for _, p := range h.workers {
		procs = append(procs, p)
	}
	for _, p := range procs {
		if p == nil {
			continue
		}
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Signal(syscall.SIGCONT)
			_ = p.cmd.Process.Kill()
			<-p.done
		}
	}
	if h.t.Failed() {
		for _, lf := range h.logFiles {
			b, _ := os.ReadFile(lf)
			lines := strings.Split(strings.TrimSpace(string(b)), "\n")
			if len(lines) > 30 {
				lines = lines[len(lines)-30:]
			}
			h.t.Logf("--- last lines of %s ---\n%s", filepath.Base(lf), strings.Join(lines, "\n"))
		}
	}
}

// --- workload --------------------------------------------------------------

func (h *harness) submitJobs() []string {
	var ids []string
	for j := range jobsCount {
		tasks := make([]map[string]any, 0, tasksPerJob)
		for i := range tasksPerJob {
			kind := kindOf(i)
			p := map[string]any{"note": h.marker}
			ma := retryAttempts
			switch kind {
			case typeEffect:
				p["ms"] = effectMs
			case typeFlaky:
				p["ms"], p["fail_attempts"] = flakyMs, flakyFails
			case typePermanent:
				ma = permanentMaxAtt
			}
			tasks = append(tasks, map[string]any{"type": kind, "payload": p, "max_attempts": ma})
			h.report.Expected[kind]++
		}
		body, _ := json.Marshal(map[string]any{"idempotency_key": fmt.Sprintf("m01-%s-%d", h.dbName, j), "tasks": tasks})
		resp, err := apiClient.Post("http://"+h.addr+"/v1/jobs", "application/json", bytes.NewReader(body))
		if err != nil {
			h.t.Fatalf("submit job %d: %v", j, err)
		}
		var out struct {
			JobID     string `json:"job_id"`
			TaskCount int    `json:"task_count"`
		}
		data, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated || json.Unmarshal(data, &out) != nil || out.TaskCount != tasksPerJob {
			h.t.Fatalf("submit job %d: HTTP %d %s", j, resp.StatusCode, data)
		}
		ids = append(ids, out.JobID)
	}
	h.report.Jobs, h.report.Tasks = ids, jobsCount*tasksPerJob
	h.fault("submitted %d jobs, %d tasks", jobsCount, jobsCount*tasksPerJob)
	return ids
}

func (h *harness) terminal(jobs []string) int64 {
	return h.scalar(`SELECT count(*) FROM flowcore.tasks WHERE job_id = ANY($1::uuid[]) AND status IN ('succeeded','failed')`, jobs)
}

func (h *harness) waitTerminal(jobs []string, n int) {
	deadline := h.t0.Add(runTimeout)
	for {
		got := h.terminal(jobs)
		if got >= int64(n) {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("only %d of %d tasks terminal after %s", got, n, runTimeout)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func (h *harness) scalar(sql string, args ...any) int64 {
	var n int64
	if err := h.db.QueryRow(h.ctx, sql, args...).Scan(&n); err != nil {
		h.t.Fatalf("query %q: %v", sql, err)
	}
	return n
}

// --- reconciliation --------------------------------------------------------

func (h *harness) check(name string, pass bool, format string, args ...any) {
	h.report.Checks = append(h.report.Checks, Check{Name: name, Pass: pass, Detail: fmt.Sprintf(format, args...)})
}

func (h *harness) reconcile(jobs []string) {
	r := h.report
	scoped := ` FROM flowcore.tasks t WHERE t.job_id = ANY($1::uuid[])`
	att := ` FROM flowcore.task_attempts a JOIN flowcore.tasks t ON t.id = a.task_id WHERE t.job_id = ANY($1::uuid[])`

	nonTerminal := h.scalar(`SELECT count(*)`+scoped+` AND t.status NOT IN ('succeeded','failed')`, jobs)
	h.check("every task terminal", nonTerminal == 0, "%d non-terminal", nonTerminal)

	wantOK := r.Expected[typeEffect] + r.Expected[typeFlaky]
	wantFail := r.Expected[typePermanent]
	r.Observed["succeeded"] = h.scalar(`SELECT count(*)`+scoped+` AND t.status = 'succeeded'`, jobs)
	r.Observed["failed"] = h.scalar(`SELECT count(*)`+scoped+` AND t.status = 'failed'`, jobs)
	h.check("succeeded/failed counts match the plan", r.Observed["succeeded"] == int64(wantOK) && r.Observed["failed"] == int64(wantFail),
		"succeeded %d (want %d), failed %d (want %d)", r.Observed["succeeded"], wantOK, r.Observed["failed"], wantFail)
	wrongType := h.scalar(`SELECT count(*)`+scoped+` AND ((t.task_type IN ($2,$3) AND t.status <> 'succeeded') OR (t.task_type = $4 AND t.status <> 'failed'))`,
		jobs, typeEffect, typeFlaky, typePermanent)
	h.check("each task type ended as planned", wrongType == 0, "%d tasks with an unexpected end state", wrongType)

	mismatch := h.scalar(`SELECT count(*)`+scoped+` AND t.attempt_count <> (SELECT count(*) FROM flowcore.task_attempts a WHERE a.task_id = t.id)`, jobs)
	h.check("attempt_count equals attempt rows", mismatch == 0, "%d tasks differ", mismatch)

	running := h.scalar(`SELECT count(*)`+att+` AND a.outcome = 'running'`, jobs)
	multiRunning := h.scalar(`SELECT count(*) FROM (SELECT a.task_id`+att+` AND a.outcome = 'running' GROUP BY a.task_id HAVING count(*) > 1) x`, jobs)
	h.check("no running attempts left, never two per task", running == 0 && multiRunning == 0, "running %d, tasks with >1 running %d", running, multiRunning)

	r.AttemptsByKind = h.groupCount(`SELECT a.outcome, count(*)`+att+` GROUP BY a.outcome`, jobs)
	r.AttemptsWorker = h.groupCount(`SELECT a.worker_id, count(*)`+att+` GROUP BY a.worker_id`, jobs)
	h.check("both workers ran attempts", r.AttemptsWorker[workerA] > 0 && r.AttemptsWorker[workerB] > 0 && len(r.AttemptsWorker) == 2,
		"attempts by worker %v", r.AttemptsWorker)

	expA := h.scalar(`SELECT count(*)`+att+` AND a.outcome = 'lease_expired' AND a.worker_id = $2`, jobs, workerA)
	expB := h.scalar(`SELECT count(*)`+att+` AND a.outcome = 'lease_expired' AND a.worker_id = $2`, jobs, workerB)
	h.check("SIGKILL'd worker's leases expired (F1)", expA > 0, "%d lease_expired attempts by %s", expA, workerA)
	h.check("SIGSTOP'd worker's leases expired (F2)", expB > 0, "%d lease_expired attempts by %s", expB, workerB)

	okAttempts := h.scalar(`SELECT count(*)`+scoped+` AND t.status = 'succeeded' AND (SELECT count(*) FROM flowcore.task_attempts a WHERE a.task_id = t.id AND a.outcome = 'succeeded') <> 1`, jobs)
	noAttempts := h.scalar(`SELECT count(*)`+scoped+` AND t.attempt_count = 0`, jobs)
	h.check("each succeeded task has exactly one succeeded attempt", okAttempts == 0 && noAttempts == 0,
		"%d succeeded tasks without exactly one succeeded attempt; %d terminal tasks with no attempt", okAttempts, noAttempts)

	// Attempts of one task never overlapped in time: each attempt started at
	// or after the previous one finished.
	overlap := h.scalar(`SELECT count(*) FROM (
  SELECT a.started_at, lag(a.finished_at) OVER (PARTITION BY a.task_id ORDER BY a.attempt_number) AS prev_finished`+att+`) x
WHERE x.started_at < x.prev_finished`, jobs)
	h.check("attempts of a task never overlapped", overlap == 0, "%d attempts started before the previous attempt finished", overlap)

	// Attempts 1..flakyFails must fail (retryable, or lease_expired if a
	// fault hit them first); success may only come on a later attempt.
	flakyBad := h.scalar(`SELECT count(*)`+att+` AND t.task_type = $2 AND ((a.attempt_number <= $3 AND a.outcome NOT IN ('retryable_failure','lease_expired')) OR (a.attempt_number > $3 AND a.outcome = 'retryable_failure'))`,
		jobs, typeFlaky, flakyFails)
	flakyRetries := h.scalar(`SELECT count(*)`+att+` AND t.task_type = $2 AND a.outcome = 'retryable_failure'`, jobs, typeFlaky)
	h.check("flaky tasks fail their planned attempts, then succeed (F7 path)", flakyBad == 0 && flakyRetries > 0,
		"%d flaky attempts out of plan; %d retryable failures recorded", flakyBad, flakyRetries)

	permBad := h.scalar(`SELECT count(*)`+scoped+` AND t.task_type = $2 AND (SELECT count(*) FROM flowcore.task_attempts a WHERE a.task_id = t.id AND a.outcome = 'permanent_failure') <> 1`,
		jobs, typePermanent)
	h.check("permanent failures stop after one failing attempt (F6)", permBad == 0, "%d permanent tasks without exactly one permanent_failure attempt", permBad)

	h.reconcileEffects(jobs)
	h.reconcileAPI(jobs)
	h.scanLogs(jobs)

	r.Pass = true
	for _, c := range r.Checks {
		r.Pass = r.Pass && c.Pass
	}
}

func (h *harness) groupCount(sql string, args ...any) map[string]int64 {
	rows, err := h.db.Query(h.ctx, sql, args...)
	if err != nil {
		h.t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			h.t.Fatal(err)
		}
		out[k] = n
	}
	if err := rows.Err(); err != nil {
		h.t.Fatal(err)
	}
	return out
}

func (h *harness) stringSet(sql string, args ...any) map[string]bool {
	rows, err := h.db.Query(h.ctx, sql, args...)
	if err != nil {
		h.t.Fatalf("query: %v", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			h.t.Fatal(err)
		}
		out[s] = true
	}
	return out
}

// reconcileEffects reads the effect directory directly: one file per task
// that applied its effect.
func (h *harness) reconcileEffects(jobs []string) {
	want := h.stringSet(`SELECT t.id::text FROM flowcore.tasks t WHERE t.job_id = ANY($1::uuid[]) AND t.task_type = $2 AND t.status = 'succeeded'`, jobs, typeEffect)
	entries, err := os.ReadDir(h.effects)
	if err != nil {
		h.t.Fatal(err)
	}
	got := map[string]int{}
	for _, e := range entries {
		got[strings.TrimSuffix(e.Name(), filepath.Ext(e.Name()))]++
	}
	missing, extra, dup := 0, 0, 0
	for id := range want {
		if got[id] == 0 {
			missing++
		}
	}
	for id, n := range got {
		if !want[id] {
			extra++
		}
		if n > 1 {
			dup++
		}
	}
	multiAttempt := h.scalar(`SELECT count(*) FROM flowcore.tasks t WHERE t.job_id = ANY($1::uuid[]) AND t.task_type = $2 AND t.attempt_count > 1`, jobs, typeEffect)
	// multiAttempt > 0 proves the faults made some effect task run again, so
	// the one-effect result covers a retried handler, not only clean runs.
	h.check("each succeeded effect task has exactly one effect", missing == 0 && extra == 0 && dup == 0 && len(got) == len(want) && multiAttempt > 0,
		"%d effects for %d succeeded effect tasks (missing %d, extra %d, duplicate %d); %d effect tasks ran more than one attempt",
		len(got), len(want), missing, extra, dup, multiAttempt)
}

// reconcileAPI compares GET /v1/jobs/{id} with SQL.
func (h *harness) reconcileAPI(jobs []string) {
	// The server is stopped by now; start a read-only instance to ask it.
	h.startServer("server-3")
	defer func() {
		h.stopProc(h.server, syscall.SIGINT, 30*time.Second)
		h.expectCleanExit(h.server)
	}()
	for _, id := range jobs {
		resp, err := apiClient.Get("http://" + h.addr + "/v1/jobs/" + id)
		if err != nil {
			h.check("API job counts match SQL", false, "GET job %s: %v", id, err)
			continue
		}
		var p struct {
			Status    string `json:"status"`
			Total     int64  `json:"total_tasks"`
			Succeeded int64  `json:"succeeded_tasks"`
			Failed    int64  `json:"failed_tasks"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&p)
		resp.Body.Close()
		ok := h.scalar(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1::uuid AND status = 'succeeded'`, id)
		fail := h.scalar(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1::uuid AND status = 'failed'`, id)
		h.check("API job counts match SQL", resp.StatusCode == 200 && p.Total == tasksPerJob && p.Succeeded == ok && p.Failed == fail,
			"job %s: HTTP %d, API status %s total %d succeeded %d failed %d; SQL succeeded %d failed %d",
			id, resp.StatusCode, p.Status, p.Total, p.Succeeded, p.Failed, ok, fail)
	}
}

// scanLogs checks that no lease token, the worker token or payload text
// reached any log line.
func (h *harness) scanLogs(jobs []string) {
	tokens := h.stringSet(`SELECT a.token::text FROM flowcore.task_attempts a JOIN flowcore.tasks t ON t.id = a.task_id WHERE t.job_id = ANY($1::uuid[])`, jobs)
	leaks := map[string]int{}
	lines := 0
	for _, lf := range h.logFiles {
		f, err := os.Open(lf)
		if err != nil {
			h.t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64<<10), 1<<20)
		for sc.Scan() {
			line := sc.Text()
			lines++
			if strings.Contains(line, h.token) {
				leaks["worker token"]++
			}
			if strings.Contains(line, h.marker) {
				leaks["payload"]++
			}
			for _, field := range uuidsIn(line) {
				if tokens[field] {
					leaks["lease token"]++
				}
			}
		}
		f.Close()
	}
	h.check("no lease token, worker token or payload in logs", len(leaks) == 0, "%d log lines from %d files scanned; leaks %v", lines, len(h.logFiles), leaks)
}

func uuidsIn(s string) []string {
	var out []string
	for i := 0; i+36 <= len(s); i++ {
		c := s[i : i+36]
		if c[8] == '-' && c[13] == '-' && c[18] == '-' && c[23] == '-' && isHex(strings.ReplaceAll(c, "-", "")) {
			out = append(out, strings.ToLower(c))
			i += 35
		}
	}
	return out
}

func isHex(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil
}

func (h *harness) writeReport() {
	r := h.report
	r.FinishedAt = time.Now().UTC()
	r.DurationMs = time.Since(h.t0).Milliseconds()
	if h.t.Failed() {
		r.Pass = false
	}
	r.Env = map[string]string{"go": goVersion(), "os": osRelease(), "lease": leaseDuration.String(),
		"workers": "2", "concurrency_per_worker": fmt.Sprint(workerConc)}
	path := os.Getenv("FLOWCORE_M01_REPORT")
	if path == "" {
		path = filepath.Join(h.work, "m01-report.json")
	}
	b, _ := json.MarshalIndent(r, "", "  ")
	if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
		h.t.Errorf("write report: %v", err)
		return
	}
	h.t.Logf("report written to %s (pass=%v)", path, r.Pass)
}

// --- helpers ---------------------------------------------------------------

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func moduleRoot(t *testing.T) string {
	out, err := exec.Command("go", "env", "GOMOD").Output()
	if err != nil || len(bytes.TrimSpace(out)) == 0 {
		t.Fatalf("go env GOMOD: %v", err)
	}
	return filepath.Dir(string(bytes.TrimSpace(out)))
}

func goVersion() string {
	out, _ := exec.Command("go", "env", "GOVERSION").Output()
	return strings.TrimSpace(string(out))
}

func osRelease() string {
	out, _ := exec.Command("uname", "-srm").Output()
	return strings.TrimSpace(string(out))
}
