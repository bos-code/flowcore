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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/api"
	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

type apiTCPFaultProxy struct {
	targetAddr string
	addr       string

	mu        sync.Mutex
	ln        net.Listener
	closed    bool
	conns     map[net.Conn]struct{}
	acceptWg  sync.WaitGroup
	sessionWg sync.WaitGroup
}

func newAPITCPFaultProxy(t *testing.T, targetAddr string) *apiTCPFaultProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &apiTCPFaultProxy{
		targetAddr: targetAddr,
		addr:       ln.Addr().String(),
		ln:         ln,
		conns:      make(map[net.Conn]struct{}),
	}
	p.startAcceptLoop(ln)
	t.Cleanup(p.Close)
	return p
}

func (p *apiTCPFaultProxy) Addr() string { return p.addr }

func (p *apiTCPFaultProxy) startAcceptLoop(ln net.Listener) {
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

func (p *apiTCPFaultProxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.ln == nil {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *apiTCPFaultProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

func (p *apiTCPFaultProxy) relay(client net.Conn) {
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

func (p *apiTCPFaultProxy) Break() {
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

func (p *apiTCPFaultProxy) Resume() error {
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

func (p *apiTCPFaultProxy) Close() {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	p.Break()
}

func buildJSONBatchPayload(idemKey string, count int, reordered bool, seqOffset int) []byte {
	var b strings.Builder
	b.Grow(count*64 + 128)
	if reordered {
		b.WriteString(`{"tasks":[`)
	} else {
		b.WriteString(`{"idempotency_key":`)
		keyJSON, _ := json.Marshal(idemKey)
		b.Write(keyJSON)
		b.WriteString(`,"tasks":[`)
	}
	for i := 0; i < count; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		seq := i + seqOffset
		if reordered {
			fmt.Fprintf(&b, `{"max_attempts":3,"payload":{"seq":%d,"k":"v"},"type":"synthetic"}`, seq)
		} else {
			fmt.Fprintf(&b, `{"type":"synthetic","payload":{"k":"v","seq":%d},"max_attempts":3}`, seq)
		}
	}
	if reordered {
		b.WriteString(`],"idempotency_key":`)
		keyJSON, _ := json.Marshal(idemKey)
		b.Write(keyJSON)
		b.WriteByte('}')
	} else {
		b.WriteString(`]}`)
	}
	return []byte(b.String())
}

func queryAPICount(t *testing.T, dsn, sql string, args ...any) int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(context.Background())
	var cnt int64
	if err := conn.QueryRow(ctx, sql, args...).Scan(&cnt); err != nil {
		t.Fatalf("query %q: %v", sql, err)
	}
	return cnt
}

func doJSONRequest(t *testing.T, client *http.Client, method, targetURL string, contentType string, body []byte) (int, http.Header, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, targetURL, reader)
	if err != nil {
		t.Fatalf("NewRequest(%s %s): %v", method, targetURL, err)
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, targetURL, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body %s %s: %v", method, targetURL, err)
	}
	return resp.StatusCode, resp.Header, raw
}

func TestPhase03_HTTPJobsLifecyclePaginationAndIdempotency(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	cfg.MaxConns = 10
	cfg.QueryTimeout = 10 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()

	var logs syncLogBuffer
	srv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store,
		Jobs:      store,
		Limits:    config.DefaultLimitsConfig(),
		Logger:    slog.New(slog.NewJSONHandler(&logs, nil)),
	}))
	defer srv.Close()

	client := &http.Client{Timeout: 15 * time.Second}

	// 1. 100-task and 1,000-task POST /v1/jobs -> 201 Created.
	var job1000ID string
	var job1000Payload []byte
	for _, count := range []int{100, 1000} {
		key := fmt.Sprintf("api-it-batch-%d", count)
		payload := buildJSONBatchPayload(key, count, false, 0)
		code, hdr, raw := doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", payload)
		if code != http.StatusCreated {
			t.Fatalf("POST /v1/jobs (%d) = %d %s, want 201", count, code, raw)
		}
		if hdr.Get("Content-Type") != "application/json" || hdr.Get("Cache-Control") != "no-store" || hdr.Get("X-Request-Id") == "" {
			t.Fatalf("unexpected headers on 201: %v", hdr)
		}
		var accepted domain.AcceptedJob
		if err := json.Unmarshal(raw, &accepted); err != nil {
			t.Fatalf("decode 201: %v (%s)", err, raw)
		}
		if accepted.JobID.IsZero() || accepted.IdempotencyKey != key || accepted.Status != domain.JobStatusQueued || accepted.TaskCount != count || accepted.Deduplicated {
			t.Fatalf("unexpected 201 body: %+v", accepted)
		}
		if loc := hdr.Get("Location"); loc != "/v1/jobs/"+accepted.JobID.String() {
			t.Fatalf("Location = %q, want /v1/jobs/%s", loc, accepted.JobID.String())
		}
		if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE id = $1`, accepted.JobID.String()); got != 1 {
			t.Fatalf("DB job count = %d, want 1", got)
		}
		if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued'`, accepted.JobID.String()); got != int64(count) {
			t.Fatalf("DB queued tasks = %d, want %d", got, count)
		}
		if count == 1000 {
			job1000ID = accepted.JobID.String()
			job1000Payload = payload
		}
	}

	// 2. Identical replay -> 200 OK, no Location header, deduplicated=true.
	code, hdr, raw := doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", job1000Payload)
	if code != http.StatusOK {
		t.Fatalf("replay POST = %d %s, want 200", code, raw)
	}
	if loc := hdr.Get("Location"); loc != "" {
		t.Fatalf("replay unexpectedly set Location=%q", loc)
	}
	var replay1 domain.AcceptedJob
	if err := json.Unmarshal(raw, &replay1); err != nil {
		t.Fatalf("decode replay1: %v", err)
	}
	if replay1.JobID.String() != job1000ID || !replay1.Deduplicated || replay1.TaskCount != 1000 {
		t.Fatalf("unexpected replay1: %+v", replay1)
	}

	// 3. Reordered JSON keys replay -> 200 OK, deduplicated=true.
	reorderedPayload := buildJSONBatchPayload("api-it-batch-1000", 1000, true, 0)
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", reorderedPayload)
	if code != http.StatusOK {
		t.Fatalf("reordered replay POST = %d %s, want 200", code, raw)
	}
	var replay2 domain.AcceptedJob
	if err := json.Unmarshal(raw, &replay2); err != nil {
		t.Fatalf("decode replay2: %v", err)
	}
	if replay2.JobID.String() != job1000ID || !replay2.Deduplicated {
		t.Fatalf("unexpected replay2: %+v", replay2)
	}

	// 4. Conflict -> 409 Conflict, idempotency_conflict, DB unchanged.
	conflictPayload := buildJSONBatchPayload("api-it-batch-1000", 1000, false, 50000)
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", conflictPayload)
	if code != http.StatusConflict {
		t.Fatalf("conflict POST = %d %s, want 409", code, raw)
	}
	var errResp api.APIErrorResponse
	if err := json.Unmarshal(raw, &errResp); err != nil {
		t.Fatalf("decode 409: %v", err)
	}
	if errResp.Error.Code != "idempotency_conflict" {
		t.Fatalf("409 error.code = %q, want idempotency_conflict", errResp.Error.Code)
	}
	if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = 'api-it-batch-1000'`); got != 1 {
		t.Fatalf("DB job count after 409 = %d, want 1", got)
	}

	// 5. GET /v1/jobs/{id} (200) and unknown UUID (404).
	code, _, raw = doJSONRequest(t, client, http.MethodGet, srv.URL+"/v1/jobs/"+job1000ID, "", nil)
	if code != http.StatusOK {
		t.Fatalf("GET /v1/jobs/{id} = %d %s, want 200", code, raw)
	}
	var summary map[string]any
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatalf("decode GET job: %v", err)
	}
	if summary["job_id"] != job1000ID ||
		summary["status"] != "queued" ||
		summary["total_tasks"] != float64(1000) ||
		summary["queued_tasks"] != float64(1000) ||
		summary["running_tasks"] != float64(0) ||
		summary["retry_wait_tasks"] != float64(0) ||
		summary["succeeded_tasks"] != float64(0) ||
		summary["failed_tasks"] != float64(0) ||
		summary["progress_percent"] != float64(0) {
		t.Fatalf("unexpected GET job summary: %v", summary)
	}

	unknownID, _ := domain.NewUUIDv7()
	code, _, raw = doJSONRequest(t, client, http.MethodGet, srv.URL+"/v1/jobs/"+unknownID.String(), "", nil)
	if code != http.StatusNotFound {
		t.Fatalf("GET unknown job = %d %s, want 404", code, raw)
	}

	// 6. GET /v1/jobs/{id}/tasks pagination (5 pages x 200 = 1,000 unique ascending IDs), 404, and [] empty filter.
	var cursor string
	pages := 0
	seen := make(map[string]struct{}, 1000)
	var prevID domain.UUID
	for {
		u := srv.URL + "/v1/jobs/" + job1000ID + "/tasks?limit=200"
		if cursor != "" {
			u += "&cursor=" + cursor
		}
		code, _, raw = doJSONRequest(t, client, http.MethodGet, u, "", nil)
		if code != http.StatusOK {
			t.Fatalf("GET tasks page %d = %d %s, want 200", pages+1, code, raw)
		}
		var page struct {
			JobID      string               `json:"job_id"`
			Tasks      []domain.TaskSummary `json:"tasks"`
			NextCursor string               `json:"next_cursor"`
			HasMore    bool                 `json:"has_more"`
		}
		if err := json.Unmarshal(raw, &page); err != nil {
			t.Fatalf("decode page %d: %v", pages+1, err)
		}
		if page.JobID != job1000ID || len(page.Tasks) != 200 {
			t.Fatalf("page %d mismatch: job=%s len=%d", pages+1, page.JobID, len(page.Tasks))
		}
		for _, task := range page.Tasks {
			tid := task.ID.String()
			if _, dup := seen[tid]; dup {
				t.Fatalf("duplicate task id %s across pagination", tid)
			}
			seen[tid] = struct{}{}
			if !prevID.IsZero() && bytes.Compare(prevID[:], task.ID[:]) >= 0 {
				t.Fatalf("non-ascending order: prev=%s curr=%s", prevID, task.ID)
			}
			prevID = task.ID
		}
		// Ensure payload/lease_token are never present in JSON output.
		if strings.Contains(string(raw), `"payload"`) || strings.Contains(string(raw), `"lease_token"`) {
			t.Fatalf("task page leaked payload or lease_token")
		}
		pages++
		if !page.HasMore {
			if page.NextCursor != "" {
				t.Fatalf("final page had next_cursor=%q", page.NextCursor)
			}
			break
		}
		if page.NextCursor == "" {
			t.Fatalf("page %d had has_more=true without next_cursor", pages)
		}
		cursor = page.NextCursor
	}
	if pages != 5 || len(seen) != 1000 {
		t.Fatalf("pagination got pages=%d unique=%d, want (5, 1000)", pages, len(seen))
	}

	// Empty status filter -> [] (never null).
	code, _, raw = doJSONRequest(t, client, http.MethodGet, srv.URL+"/v1/jobs/"+job1000ID+"/tasks?status=running", "", nil)
	if code != http.StatusOK || !strings.Contains(string(raw), `"tasks":[]`) {
		t.Fatalf("empty status filter got %d %s, want 200 with \"tasks\":[]", code, raw)
	}

	// Unknown job tasks -> 404.
	code, _, raw = doJSONRequest(t, client, http.MethodGet, srv.URL+"/v1/jobs/"+unknownID.String()+"/tasks", "", nil)
	if code != http.StatusNotFound {
		t.Fatalf("GET unknown job tasks = %d %s, want 404", code, raw)
	}
}

func TestPhase03_HTTPConcurrencyBursts(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	cfg.MaxConns = 10
	cfg.QueryTimeout = 10 * time.Second

	store, err := postgres.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()

	srv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store,
		Jobs:      store,
		Limits:    config.DefaultLimitsConfig(),
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}))
	defer srv.Close()

	client := &http.Client{Timeout: 15 * time.Second}

	t.Run("16_identical_concurrent_http", func(t *testing.T) {
		const n = 16
		const key = "http-conc-identical-16"
		payload := buildJSONBatchPayload(key, 20, false, 0)

		gate := make(chan struct{})
		type res struct {
			code int
			body domain.AcceptedJob
			err  error
		}
		results := make([]res, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-gate
				req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/jobs", bytes.NewReader(payload))
				if err != nil {
					results[idx].err = err
					return
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					results[idx].err = err
					return
				}
				defer resp.Body.Close()
				raw, _ := io.ReadAll(resp.Body)
				results[idx].code = resp.StatusCode
				if err := json.Unmarshal(raw, &results[idx].body); err != nil {
					results[idx].err = fmt.Errorf("decode (%d %s): %w", resp.StatusCode, raw, err)
				}
			}(i)
		}
		close(gate)
		wg.Wait()

		var c201, c200 int
		var jobID string
		for i, r := range results {
			if r.err != nil {
				t.Fatalf("worker %d err: %v", i, r.err)
			}
			if jobID == "" {
				jobID = r.body.JobID.String()
			} else if r.body.JobID.String() != jobID {
				t.Fatalf("worker %d job_id=%s, want %s", i, r.body.JobID, jobID)
			}
			switch r.code {
			case http.StatusCreated:
				c201++
				if r.body.Deduplicated {
					t.Fatalf("worker %d 201 had deduplicated=true", i)
				}
			case http.StatusOK:
				c200++
				if !r.body.Deduplicated {
					t.Fatalf("worker %d 200 had deduplicated=false", i)
				}
			default:
				t.Fatalf("worker %d unexpected status %d", i, r.code)
			}
		}
		if c201 != 1 || c200 != n-1 {
			t.Fatalf("201=%d 200=%d, want (1, %d)", c201, c200, n-1)
		}
		if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 1 {
			t.Fatalf("DB job rows = %d, want 1", got)
		}
		if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, jobID); got != 20 {
			t.Fatalf("DB task rows = %d, want 20", got)
		}
	})

	t.Run("16_conflicting_concurrent_http", func(t *testing.T) {
		const n = 16
		const key = "http-conc-conflicting-16"

		gate := make(chan struct{})
		codes := make([]int, n)
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				payload := buildJSONBatchPayload(key, 10, false, idx*100)
				<-gate
				req, err := http.NewRequest(http.MethodPost, srv.URL+"/v1/jobs", bytes.NewReader(payload))
				if err != nil {
					errs[idx] = err
					return
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					errs[idx] = err
					return
				}
				defer resp.Body.Close()
				_, _ = io.Copy(io.Discard, resp.Body)
				codes[idx] = resp.StatusCode
			}(i)
		}
		close(gate)
		wg.Wait()

		var c201, c409 int
		for i := 0; i < n; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d err: %v", i, errs[i])
			}
			switch codes[i] {
			case http.StatusCreated:
				c201++
			case http.StatusConflict:
				c409++
			default:
				t.Fatalf("worker %d unexpected status %d", i, codes[i])
			}
		}
		if c201 != 1 || c409 != n-1 {
			t.Fatalf("201=%d 409=%d, want (1, %d)", c201, c409, n-1)
		}
		if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 1 {
			t.Fatalf("DB job rows = %d, want 1", got)
		}
	})
}

func TestPhase03_HTTPInputAndLimitBoundaries(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	cfg.MaxConns = 4
	cfg.QueryTimeout = 15 * time.Second

	store, err := postgres.New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()

	limits := config.DefaultLimitsConfig()
	srv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store,
		Jobs:      store,
		Limits:    limits,
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}))
	defer srv.Close()

	client := &http.Client{Timeout: 20 * time.Second}

	// 1. 415 Unsupported Media Type for non-JSON or missing Content-Type.
	for _, ct := range []string{"", "text/plain", "application/xml"} {
		code, _, _ := doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", ct, []byte(`{"idempotency_key":"ct","tasks":[{"type":"t"}]}`))
		if code != http.StatusUnsupportedMediaType {
			t.Fatalf("Content-Type %q got %d, want 415", ct, code)
		}
	}

	// 2. 413 at MaxRequestBodyBytes+1 (both default 16 MiB+1 and exact byte-level 4096 vs 4097).
	overDefault := make([]byte, limits.MaxRequestBodyBytes+1)
	copy(overDefault, `{"idempotency_key":"big","tasks":[{"type":"t","payload":{"p":"`)
	for i := len(`{"idempotency_key":"big","tasks":[{"type":"t","payload":{"p":"`); i < len(overDefault); i++ {
		overDefault[i] = 'a'
	}
	code, _, _ := doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", overDefault)
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("MaxRequestBodyBytes+1 (%d) got %d, want 413", len(overDefault), code)
	}

	smallLimits := config.DefaultLimitsConfig()
	smallLimits.MaxRequestBodyBytes = 4096
	smallSrv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store,
		Jobs:      store,
		Limits:    smallLimits,
		Logger:    slog.New(slog.NewJSONHandler(io.Discard, nil)),
	}))
	defer smallSrv.Close()

	prefix := `{"idempotency_key":"body-exact-4096","tasks":[{"type":"t","payload":{"pad":"`
	suffix := `"}}]}`
	exactPad := int(smallLimits.MaxRequestBodyBytes) - len(prefix) - len(suffix)
	exactBody := []byte(prefix + strings.Repeat("x", exactPad) + suffix)
	code, _, raw := doJSONRequest(t, client, http.MethodPost, smallSrv.URL+"/v1/jobs", "application/json", exactBody)
	if code != http.StatusCreated {
		t.Fatalf("exact MaxRequestBodyBytes (%d) got %d %s, want 201", len(exactBody), code, raw)
	}
	overSmallBody := []byte(prefix + strings.Repeat("x", exactPad+1) + suffix)
	code, _, _ = doJSONRequest(t, client, http.MethodPost, smallSrv.URL+"/v1/jobs", "application/json", overSmallBody)
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("MaxRequestBodyBytes+1 (%d) got %d, want 413", len(overSmallBody), code)
	}

	// 3. MaxTaskTypeBytes (128 accepted -> 201, 129 -> 400).
	maxType := strings.Repeat("t", limits.MaxTaskTypeBytes)
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json",
		[]byte(fmt.Sprintf(`{"idempotency_key":"lim-type-ok","tasks":[{"type":%q}]}`, maxType)))
	if code != http.StatusCreated {
		t.Fatalf("MaxTaskTypeBytes exact got %d %s, want 201", code, raw)
	}
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json",
		[]byte(fmt.Sprintf(`{"idempotency_key":"lim-type-over","tasks":[{"type":%q}]}`, strings.Repeat("t", limits.MaxTaskTypeBytes+1))))
	if code != http.StatusBadRequest {
		t.Fatalf("MaxTaskTypeBytes+1 got %d %s, want 400", code, raw)
	}

	// 4. MaxIdempotencyKeyBytes (256 accepted -> 201, 257 -> 400).
	maxKey := strings.Repeat("k", limits.MaxIdempotencyKeyBytes)
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json",
		[]byte(fmt.Sprintf(`{"idempotency_key":%q,"tasks":[{"type":"t"}]}`, maxKey)))
	if code != http.StatusCreated {
		t.Fatalf("MaxIdempotencyKeyBytes exact got %d %s, want 201", code, raw)
	}
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json",
		[]byte(fmt.Sprintf(`{"idempotency_key":%q,"tasks":[{"type":"t"}]}`, strings.Repeat("k", limits.MaxIdempotencyKeyBytes+1))))
	if code != http.StatusBadRequest {
		t.Fatalf("MaxIdempotencyKeyBytes+1 got %d %s, want 400", code, raw)
	}

	// 5. MaxTaskPayloadBytes (65536 PG jsonb::text exact boundary accepted -> 201, 65537 -> 400).
	// `{"p":"<pad>"}` formats in PostgreSQL jsonb::text as `{"p": "<pad>"}` (9 fixed bytes + pad).
	exactPayloadPad := limits.MaxTaskPayloadBytes - len(`{"p": ""}`)
	maxPayloadBody := []byte(fmt.Sprintf(`{"idempotency_key":"lim-payload-ok","tasks":[{"type":"t","payload":{"p":%q}}]}`, strings.Repeat("z", exactPayloadPad)))
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", maxPayloadBody)
	if code != http.StatusCreated {
		t.Fatalf("MaxTaskPayloadBytes exact (%d PG bytes) got %d %s, want 201", limits.MaxTaskPayloadBytes, code, raw)
	}
	var acceptedPayloadJob domain.AcceptedJob
	_ = json.Unmarshal(raw, &acceptedPayloadJob)
	overPayloadBody := []byte(fmt.Sprintf(`{"idempotency_key":"lim-payload-over","tasks":[{"type":"t","payload":{"p":%q}}]}`, strings.Repeat("z", exactPayloadPad+1)))
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", overPayloadBody)
	if code != http.StatusBadRequest {
		t.Fatalf("MaxTaskPayloadBytes+1 got %d %s, want 400", code, raw)
	}

	// 6. MaxTasksPerJob (5000 accepted -> 201, 5001 -> 400).
	maxBatch := buildJSONBatchPayload("lim-tasks-5000-ok", limits.MaxTasksPerJob, false, 0)
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", maxBatch)
	if code != http.StatusCreated {
		t.Fatalf("MaxTasksPerJob (%d) got %d %s, want 201", limits.MaxTasksPerJob, code, raw)
	}
	overBatch := buildJSONBatchPayload("lim-tasks-5001-over", limits.MaxTasksPerJob+1, false, 0)
	code, _, raw = doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", overBatch)
	if code != http.StatusBadRequest {
		t.Fatalf("MaxTasksPerJob+1 (%d) got %d %s, want 400", limits.MaxTasksPerJob+1, code, raw)
	}

	// 7. MaxPageLimit (200 accepted -> 200, 201 -> 400).
	code, _, raw = doJSONRequest(t, client, http.MethodGet, fmt.Sprintf("%s/v1/jobs/%s/tasks?limit=%d", srv.URL, acceptedPayloadJob.JobID, limits.MaxPageLimit), "", nil)
	if code != http.StatusOK {
		t.Fatalf("MaxPageLimit (%d) got %d %s, want 200", limits.MaxPageLimit, code, raw)
	}
	code, _, raw = doJSONRequest(t, client, http.MethodGet, fmt.Sprintf("%s/v1/jobs/%s/tasks?limit=%d", srv.URL, acceptedPayloadJob.JobID, limits.MaxPageLimit+1), "", nil)
	if code != http.StatusBadRequest {
		t.Fatalf("MaxPageLimit+1 (%d) got %d %s, want 400", limits.MaxPageLimit+1, code, raw)
	}
}

func TestPhase03_HTTPDatabaseOutageReturns503WithZeroRowsAndNoSecretLeakage(t *testing.T) {
	adminURL := requireAPIIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	targetAddr := u.Host
	if u.Port() == "" {
		targetAddr = net.JoinHostPort(u.Hostname(), "5432")
	}

	const secretUser = "flowcore_outage_role"
	const secretPass = "super_secret_outage_pw_03"
	const secretToken = "tok_secret_outage_03"
	const secretPayload = "PAYLOAD_SECRET_TOKEN_XYZ_987"

	roleIdent := pgx.Identifier{secretUser}.Sanitize()
	dbIdent := pgx.Identifier{dbName}.Sanitize()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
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
			_, _ = ac.Exec(cleanCtx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1`, secretUser)
			_, _ = ac.Exec(cleanCtx, fmt.Sprintf("DROP OWNED BY %s", roleIdent))
			_, _ = ac.Exec(cleanCtx, fmt.Sprintf("DROP ROLE IF EXISTS %s", roleIdent))
			_ = ac.Close(context.Background())
		}
	})
	execOnDB(t, dsn, fmt.Sprintf("GRANT USAGE ON SCHEMA flowcore TO %s", roleIdent))
	execOnDB(t, dsn, fmt.Sprintf("GRANT SELECT ON flowcore.schema_migrations TO %s", roleIdent))
	execOnDB(t, dsn, fmt.Sprintf("GRANT SELECT, INSERT, UPDATE ON flowcore.jobs, flowcore.tasks, flowcore.task_attempts TO %s", roleIdent))

	proxy := newAPITCPFaultProxy(t, targetAddr)
	proxiedSecretDSN := withQueryParam(t, withUser(t, withDatabase(t, dsn, dbName), secretUser, secretPass), "application_name", secretToken)
	proxiedU, _ := url.Parse(proxiedSecretDSN)
	proxiedU.Host = proxy.Addr()

	cfg := newTestConfig(proxiedU.String())
	cfg.MaxConns = 4
	cfg.ConnectTimeout = 1 * time.Second
	cfg.HealthTimeout = 1 * time.Second
	cfg.QueryTimeout = 2 * time.Second

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()

	var logs syncLogBuffer
	srv := httptest.NewServer(api.NewServerHandler(api.ServerDependencies{
		Readiness: store,
		Jobs:      store,
		Limits:    config.DefaultLimitsConfig(),
		Logger:    slog.New(slog.NewJSONHandler(&logs, nil)),
	}))
	defer srv.Close()

	client := &http.Client{Timeout: 5 * time.Second}

	// Verify healthy first.
	code, _, _, _ := getHealth(t, client, srv.URL+"/health/ready")
	if code != http.StatusOK {
		t.Fatalf("initial /health/ready = %d, want 200", code)
	}

	// Cut PG proxy before POST /v1/jobs.
	proxy.Break()

	body := fmt.Sprintf(`{"idempotency_key":"outage-http-job","tasks":[{"type":"email","payload":{"secret":%q}}]}`, secretPayload)
	code, _, raw := doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", []byte(body))
	if code != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/jobs during outage = %d %s, want 503", code, raw)
	}
	var errResp api.APIErrorResponse
	if err := json.Unmarshal(raw, &errResp); err != nil {
		t.Fatalf("decode 503: %v", err)
	}
	if errResp.Error.Code != "database_unavailable" && errResp.Error.Code != "database_timeout" {
		t.Fatalf("503 error.code = %q, want database_unavailable or database_timeout", errResp.Error.Code)
	}

	combined := string(raw) + "\n" + logs.String()
	for _, sensitive := range []string{
		secretUser,
		secretPass,
		secretToken,
		secretPayload,
		"postgres://",
		"postgresql://",
		"INSERT INTO",
		"flowcore.jobs",
	} {
		if strings.Contains(combined, sensitive) {
			t.Fatalf("HTTP response or logs leaked %q:\n%s", sensitive, combined)
		}
	}

	// Resume proxy and verify zero DB rows were written and subsequent POST succeeds.
	if err := proxy.Resume(); err != nil {
		t.Fatalf("proxy.Resume: %v", err)
	}
	if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.jobs`); got != 0 {
		t.Fatalf("expected 0 jobs after outage POST, got %d", got)
	}
	if got := queryAPICount(t, dsn, `SELECT count(*) FROM flowcore.tasks`); got != 0 {
		t.Fatalf("expected 0 tasks after outage POST, got %d", got)
	}

	var recovered bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		c, _, _ := doJSONRequest(t, client, http.MethodPost, srv.URL+"/v1/jobs", "application/json", []byte(body))
		if c == http.StatusCreated {
			recovered = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !recovered {
		t.Fatal("POST /v1/jobs did not recover to 201 after proxy resumed")
	}
}
