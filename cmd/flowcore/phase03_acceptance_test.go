//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

func buildAcceptanceBatchJSON(idemKey string, count int, reordered bool, seqOffset int) []byte {
	var b strings.Builder
	b.Grow(count*64 + 128)
	keyJSON, _ := json.Marshal(idemKey)
	if reordered {
		b.WriteString(`{"tasks":[`)
	} else {
		b.WriteString(`{"idempotency_key":`)
		b.Write(keyJSON)
		b.WriteString(`,"tasks":[`)
	}
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		seq := i + seqOffset
		if reordered {
			fmt.Fprintf(&b, `{"max_attempts":3,"payload":{"seq":%d},"type":"synthetic"}`, seq)
		} else {
			fmt.Fprintf(&b, `{"type":"synthetic","payload":{"seq":%d},"max_attempts":3}`, seq)
		}
	}
	if reordered {
		b.WriteString(`],"idempotency_key":`)
		b.Write(keyJSON)
		b.WriteByte('}')
	} else {
		b.WriteString(`]}`)
	}
	return []byte(b.String())
}

func httpCallJSON(t *testing.T, client *http.Client, method, targetURL string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	var r io.Reader
	if body != nil {
		r = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, targetURL, r)
	if err != nil {
		t.Fatalf("NewRequest(%s %s): %v", method, targetURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, targetURL, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, targetURL, err)
	}
	return resp.StatusCode, resp.Header, raw
}

func stopCompiledServerClean(t *testing.T, srv *runningServer, step string) time.Duration {
	t.Helper()
	start := time.Now()
	if err := sendGracefulInterrupt(srv.cmd); err != nil {
		t.Fatalf("%s sendGracefulInterrupt: %v", step, err)
	}
	select {
	case <-srv.exited:
		if srv.waitErr != nil {
			t.Fatalf("%s flowcore exited non-zero on graceful shutdown: %v\nlogs:\n%s", step, srv.waitErr, srv.logs.String())
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("%s timed out waiting for graceful shutdown\nlogs:\n%s", step, srv.logs.String())
	}
	return time.Since(start)
}

func TestPhase03_CompiledBinary22StepAcceptance(t *testing.T) {
	adminURL := requireAcceptanceEnv(t)

	// Step 1: Build compiled flowcore and migrate binaries and provision isolated temp DB + proxy.
	flowcoreBin, migrateBin := buildAcceptanceBinaries(t)
	dbName, dsn := createTempDB(t, adminURL)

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
	listenAddr := reserveLoopbackPort(t)
	baseURL := "http://" + listenAddr

	// Step 2: Run compiled migrate binary against temp DB.
	migCtx, migCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer migCancel()
	migCmd := exec.CommandContext(migCtx, migrateBin)
	migCmd.Env = envWithOverrides(pgEnvFromURL(t, dsn))
	if migOut, err := migCmd.CombinedOutput(); err != nil {
		t.Fatalf("Step 2 migrate failed: %v\n%s", err, string(migOut))
	}

	serverEnv := map[string]string{
		"FLOWCORE_LISTEN_ADDR":            listenAddr,
		"FLOWCORE_DATABASE_URL":           proxiedDSN,
		"FLOWCORE_DB_MAX_CONNS":           "10",
		"FLOWCORE_DB_MIN_CONNS":           "0",
		"FLOWCORE_DB_CONNECT_TIMEOUT":     "2s",
		"FLOWCORE_DB_HEALTH_TIMEOUT":      "2s",
		"FLOWCORE_DB_QUERY_TIMEOUT":       "10s",
		"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "5s",
	}

	// Step 3: Start compiled flowcore binary.
	srv1 := startCompiledServer(t, flowcoreBin, serverEnv)
	client := &http.Client{Timeout: 15 * time.Second}

	// Step 4: Verify /health/live=200 and /health/ready=200.
	pollHealth(t, client, baseURL+"/health/live", http.StatusOK, "alive", "", 15*time.Second, srv1)
	pollHealth(t, client, baseURL+"/health/ready", http.StatusOK, "ready", "", 15*time.Second, srv1)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	dbConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect(dsn): %v", err)
	}
	defer dbConn.Close(context.Background())

	queryDBCount := func(sql string, args ...any) int64 {
		t.Helper()
		var cnt int64
		if err := dbConn.QueryRow(ctx, sql, args...).Scan(&cnt); err != nil {
			t.Fatalf("SQL %q failed: %v", sql, err)
		}
		return cnt
	}

	// Step 5: Generate and submit 1,000-task job via POST /v1/jobs -> 201 Created.
	idemKey1 := fmt.Sprintf("p3-acc-1000-%d", time.Now().UnixNano())
	payload1 := buildAcceptanceBatchJSON(idemKey1, 1000, false, 0)
	code, hdr, raw := httpCallJSON(t, client, http.MethodPost, baseURL+"/v1/jobs", payload1)
	if code != http.StatusCreated {
		t.Fatalf("Step 5 POST /v1/jobs = %d %s, want 201", code, raw)
	}
	var created1 domain.AcceptedJob
	if err := json.Unmarshal(raw, &created1); err != nil {
		t.Fatalf("Step 5 decode: %v", err)
	}
	if created1.JobID.IsZero() || created1.IdempotencyKey != idemKey1 || created1.Status != domain.JobStatusQueued || created1.TaskCount != 1000 || created1.Deduplicated {
		t.Fatalf("Step 5 unexpected AcceptedJob: %+v", created1)
	}
	if hdr.Get("Location") != "/v1/jobs/"+created1.JobID.String() {
		t.Fatalf("Step 5 Location = %q, want /v1/jobs/%s", hdr.Get("Location"), created1.JobID)
	}
	jobID1 := created1.JobID.String()

	// Step 6: Independent PostgreSQL verification: 1 job row + 1,000 queued task rows.
	if got := queryDBCount(`SELECT count(*) FROM flowcore.jobs WHERE id = $1 AND idempotency_key = $2`, jobID1, idemKey1); got != 1 {
		t.Fatalf("Step 6 DB job count = %d, want 1", got)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued'`, jobID1); got != 1000 {
		t.Fatalf("Step 6 DB queued tasks = %d, want 1000", got)
	}

	// Step 7: GET /v1/jobs/{id} summary + unknown UUID 404.
	verifyJobSummary := func(step string) {
		t.Helper()
		c, _, b := httpCallJSON(t, client, http.MethodGet, baseURL+"/v1/jobs/"+jobID1, nil)
		if c != http.StatusOK {
			t.Fatalf("%s GET /v1/jobs/{id} = %d %s, want 200", step, c, b)
		}
		var summary map[string]any
		if err := json.Unmarshal(b, &summary); err != nil {
			t.Fatalf("%s decode summary: %v", step, err)
		}
		if summary["job_id"] != jobID1 ||
			summary["status"] != "queued" ||
			summary["total_tasks"] != float64(1000) ||
			summary["queued_tasks"] != float64(1000) ||
			summary["running_tasks"] != float64(0) ||
			summary["retry_wait_tasks"] != float64(0) ||
			summary["succeeded_tasks"] != float64(0) ||
			summary["failed_tasks"] != float64(0) ||
			summary["progress_percent"] != float64(0) {
			t.Fatalf("%s unexpected summary: %v", step, summary)
		}
	}
	verifyJobSummary("Step 7")

	code, _, raw = httpCallJSON(t, client, http.MethodGet, baseURL+"/v1/jobs/ffffffff-ffff-ffff-ffff-ffffffffffff", nil)
	if code != http.StatusNotFound {
		t.Fatalf("Step 7 GET unknown job = %d %s, want 404", code, raw)
	}
	code, _, raw = httpCallJSON(t, client, http.MethodGet, baseURL+"/v1/jobs/00000000-0000-0000-0000-000000000000", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("Step 7 GET zero UUID job = %d %s, want 400", code, raw)
	}

	// Steps 8-9: Iterate GET /v1/jobs/{id}/tasks?limit=200 (5 pages, 1,000 unique ascending IDs).
	var cursor string
	pages := 0
	seen := make(map[string]struct{}, 1000)
	var prevID domain.UUID
	for {
		target := fmt.Sprintf("%s/v1/jobs/%s/tasks?limit=200", baseURL, jobID1)
		if cursor != "" {
			target += "&cursor=" + cursor
		}
		c, _, b := httpCallJSON(t, client, http.MethodGet, target, nil)
		if c != http.StatusOK {
			t.Fatalf("Step 8 page %d = %d %s, want 200", pages+1, c, b)
		}
		var page struct {
			JobID      string               `json:"job_id"`
			Tasks      []domain.TaskSummary `json:"tasks"`
			NextCursor string               `json:"next_cursor"`
			HasMore    bool                 `json:"has_more"`
		}
		if err := json.Unmarshal(b, &page); err != nil {
			t.Fatalf("Step 8 decode page %d: %v", pages+1, err)
		}
		if page.JobID != jobID1 || len(page.Tasks) != 200 {
			t.Fatalf("Step 8 page %d mismatch: job=%s len=%d", pages+1, page.JobID, len(page.Tasks))
		}
		for _, task := range page.Tasks {
			tid := task.ID.String()
			if _, dup := seen[tid]; dup {
				t.Fatalf("Step 9 duplicate task ID %s", tid)
			}
			seen[tid] = struct{}{}
			if !prevID.IsZero() && bytes.Compare(prevID[:], task.ID[:]) >= 0 {
				t.Fatalf("Step 9 non-ascending task ID: prev=%s curr=%s", prevID, task.ID)
			}
			prevID = task.ID
		}
		pages++
		if !page.HasMore {
			if page.NextCursor != "" {
				t.Fatalf("Step 9 final page had next_cursor=%q", page.NextCursor)
			}
			break
		}
		if page.NextCursor == "" {
			t.Fatalf("Step 8 page %d has_more=true without next_cursor", pages)
		}
		cursor = page.NextCursor
	}
	if pages != 5 || len(seen) != 1000 {
		t.Fatalf("Step 9 got pages=%d unique=%d, want (5, 1000)", pages, len(seen))
	}

	// Step 10: Identical replay -> 200, deduplicated=true.
	code, _, raw = httpCallJSON(t, client, http.MethodPost, baseURL+"/v1/jobs", payload1)
	if code != http.StatusOK {
		t.Fatalf("Step 10 replay = %d %s, want 200", code, raw)
	}
	var replay1 domain.AcceptedJob
	_ = json.Unmarshal(raw, &replay1)
	if replay1.JobID.String() != jobID1 || !replay1.Deduplicated || replay1.TaskCount != 1000 {
		t.Fatalf("Step 10 replay body: %+v", replay1)
	}

	// Step 11: Equivalent reordered-key JSON replay -> 200, deduplicated=true, zero extra DB rows.
	payload1Reordered := buildAcceptanceBatchJSON(idemKey1, 1000, true, 0)
	code, _, raw = httpCallJSON(t, client, http.MethodPost, baseURL+"/v1/jobs", payload1Reordered)
	if code != http.StatusOK {
		t.Fatalf("Step 11 reordered replay = %d %s, want 200", code, raw)
	}
	var replay2 domain.AcceptedJob
	_ = json.Unmarshal(raw, &replay2)
	if replay2.JobID.String() != jobID1 || !replay2.Deduplicated {
		t.Fatalf("Step 11 replay body: %+v", replay2)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, idemKey1); got != 1 {
		t.Fatalf("Step 11 DB job count = %d, want 1", got)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, jobID1); got != 1000 {
		t.Fatalf("Step 11 DB task count = %d, want 1000", got)
	}

	// Steps 12-13: Conflicting payload on same key -> 409 idempotency_conflict, zero extra DB rows.
	payload1Conflict := buildAcceptanceBatchJSON(idemKey1, 1000, false, 10000)
	code, _, raw = httpCallJSON(t, client, http.MethodPost, baseURL+"/v1/jobs", payload1Conflict)
	if code != http.StatusConflict {
		t.Fatalf("Step 12 conflict = %d %s, want 409", code, raw)
	}
	if !strings.Contains(string(raw), `"idempotency_conflict"`) {
		t.Fatalf("Step 12 expected idempotency_conflict in %s", raw)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, idemKey1); got != 1 {
		t.Fatalf("Step 13 DB job count = %d, want 1", got)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, jobID1); got != 1000 {
		t.Fatalf("Step 13 DB task count = %d, want 1000", got)
	}

	// Steps 14-15: 10-way concurrent duplicate POST /v1/jobs -> 1x 201 + 9x 200, shared job_id, 1 DB job + 10 tasks.
	idemKey2 := fmt.Sprintf("p3-acc-conc10-%d", time.Now().UnixNano())
	payload2 := buildAcceptanceBatchJSON(idemKey2, 10, false, 0)
	const concN = 10
	gate := make(chan struct{})
	type concRes struct {
		code int
		raw  string
		job  domain.AcceptedJob
		err  error
	}
	concResults := make([]concRes, concN)
	var wg sync.WaitGroup
	for i := 0; i < concN; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/jobs", bytes.NewReader(payload2))
			if err != nil {
				concResults[idx].err = err
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				concResults[idx].err = err
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			concResults[idx].code = resp.StatusCode
			concResults[idx].raw = string(b)
			if resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusOK {
				if err := json.Unmarshal(b, &concResults[idx].job); err != nil {
					concResults[idx].err = fmt.Errorf("decode (%d %s): %w", resp.StatusCode, b, err)
				}
			}
		}(i)
	}
	close(gate)
	wg.Wait()

	var c201, c200 int
	var jobID2 string
	for i, r := range concResults {
		if r.err != nil {
			t.Fatalf("Step 15 worker %d err: %v", i, r.err)
		}
		switch r.code {
		case http.StatusCreated:
			c201++
		case http.StatusOK:
			c200++
		default:
			t.Fatalf("Step 15 worker %d unexpected status %d body=%s\nserver logs:\n%s", i, r.code, r.raw, srv1.logs.String())
		}
		if jobID2 == "" {
			jobID2 = r.job.JobID.String()
		} else if r.job.JobID.String() != jobID2 {
			t.Fatalf("Step 15 worker %d job_id=%s, want %s (body=%s)", i, r.job.JobID, jobID2, r.raw)
		}
	}
	if c201 != 1 || c200 != 9 {
		t.Fatalf("Step 15 201=%d 200=%d, want (1, 9)", c201, c200)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.jobs WHERE id = $1 AND idempotency_key = $2`, jobID2, idemKey2); got != 1 {
		t.Fatalf("Step 15 DB job count = %d, want 1", got)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued'`, jobID2); got != 10 {
		t.Fatalf("Step 15 DB task count = %d, want 10", got)
	}

	// Steps 16-17: Gracefully stop and restart compiled flowcore binary; verify persistence survival.
	restartStopDur := stopCompiledServerClean(t, srv1, "Step 16")
	listenAddr2 := reserveLoopbackPort(t)
	baseURL = "http://" + listenAddr2
	serverEnv["FLOWCORE_LISTEN_ADDR"] = listenAddr2
	srv2 := startCompiledServer(t, flowcoreBin, serverEnv)

	pollHealth(t, client, baseURL+"/health/ready", http.StatusOK, "ready", "", 15*time.Second, srv2)
	verifyJobSummary("Step 17")

	// Step 18: Simulate PostgreSQL outage via proxy -> /health/ready=503, /health/live=200, POST /v1/jobs=503.
	outageStart := time.Now()
	proxy.Break()
	pollHealth(t, client, baseURL+"/health/ready", http.StatusServiceUnavailable, "not_ready", postgres.ReasonDatabaseUnavailable, 15*time.Second, srv2)
	outageDetectDur := time.Since(outageStart)
	pollHealth(t, client, baseURL+"/health/live", http.StatusOK, "alive", "", 5*time.Second, srv2)

	outagePostPayload := buildAcceptanceBatchJSON("during-outage-key", 5, false, 0)
	code, _, raw = httpCallJSON(t, client, http.MethodPost, baseURL+"/v1/jobs", outagePostPayload)
	if code != http.StatusServiceUnavailable {
		t.Fatalf("Step 18 POST /v1/jobs during outage = %d %s, want 503", code, raw)
	}

	// Step 19: Restore PostgreSQL reachability and wait for automatic /health/ready=200 recovery.
	recoveryStart := time.Now()
	if err := proxy.Resume(); err != nil {
		t.Fatalf("Step 19 proxy.Resume: %v", err)
	}
	pollHealth(t, client, baseURL+"/health/ready", http.StatusOK, "ready", "", 20*time.Second, srv2)
	recoveryDur := time.Since(recoveryStart)

	// Step 20: Verify GET /v1/jobs/{id} still returns 1,000 queued tasks after DB outage.
	verifyJobSummary("Step 20")

	// Step 21: Repeat identical POST /v1/jobs after DB recovery -> 200 deduplicated=true, zero extra rows.
	code, _, raw = httpCallJSON(t, client, http.MethodPost, baseURL+"/v1/jobs", payload1)
	if code != http.StatusOK {
		t.Fatalf("Step 21 post-outage replay = %d %s, want 200", code, raw)
	}
	var replayAfterOutage domain.AcceptedJob
	_ = json.Unmarshal(raw, &replayAfterOutage)
	if replayAfterOutage.JobID.String() != jobID1 || !replayAfterOutage.Deduplicated {
		t.Fatalf("Step 21 replay body: %+v", replayAfterOutage)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.jobs`); got != 2 {
		t.Fatalf("Step 21 total DB jobs = %d, want 2", got)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, jobID1); got != 1000 {
		t.Fatalf("Step 21 DB tasks job1 = %d, want 1000", got)
	}
	if got := queryDBCount(`SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, jobID2); got != 10 {
		t.Fatalf("Step 21 DB tasks job2 = %d, want 10", got)
	}

	// Step 22: Clean interrupt shutdown and verify 0 leaked pg_stat_activity sessions.
	finalShutdownDur := stopCompiledServerClean(t, srv2, "Step 22")
	if !strings.Contains(srv2.logs.String(), "server shutdown complete") {
		t.Fatalf("Step 22 missing 'server shutdown complete' in logs:\n%s", srv2.logs.String())
	}

	adminConn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("Step 22 connectAdmin: %v", err)
	}
	defer adminConn.Close(context.Background())

	var leftover int64
	deadline := time.Now().Add(3 * time.Second)
	for {
		if err := adminConn.QueryRow(ctx, `
			SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = $1 AND application_name = 'flowcore'
		`, dbName).Scan(&leftover); err != nil {
			t.Fatalf("Step 22 pg_stat_activity query: %v", err)
		}
		if leftover == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if leftover != 0 {
		t.Fatalf("Step 22 found %d leaked flowcore connections in pg_stat_activity", leftover)
	}

	t.Logf("Phase 03 22-step acceptance timings: restart_stop=%s outage_detect=%s recovery=%s final_shutdown=%s leftover_conns=%d",
		restartStopDur, outageDetectDur, recoveryDur, finalShutdownDur, leftover)
}
