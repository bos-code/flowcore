//go:build integration

package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
)

func buildSyntheticSubmission(t *testing.T, idemKey string, count int, seqOffset int) domain.JobSubmission {
	t.Helper()
	tasks := make([]domain.RawTaskInput, count)
	for i := 0; i < count; i++ {
		maxAtt := int32(3)
		tasks[i] = domain.RawTaskInput{
			Type:        "synthetic",
			Payload:     []byte(fmt.Sprintf(`{"seq":%d,"batch":"store-it"}`, i+seqOffset)),
			MaxAttempts: &maxAtt,
		}
	}
	sub, err := domain.NormalizeAndValidateSubmission(domain.RawJobSubmission{
		IdempotencyKey: idemKey,
		Tasks:          tasks,
	}, config.DefaultLimitsConfig())
	if err != nil {
		t.Fatalf("NormalizeAndValidateSubmission(%s, %d): %v", idemKey, count, err)
	}
	return sub
}

func setupMigratedStore(t *testing.T, maxConns int32) (*postgres.Store, string, string) {
	t.Helper()
	adminURL := requireIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	cfg := newTestConfig(dsn)
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.QueryTimeout = 10 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New failed: %v", err)
	}
	t.Cleanup(store.Close)
	return store, dbName, dsn
}

func targetAddrFromDSN(t *testing.T, dsn string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	if u.Port() == "" {
		return net.JoinHostPort(u.Hostname(), "5432")
	}
	return u.Host
}

func TestPhase03_CreateJobAtomic100And1000Tasks(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, count := range []int{100, 1000} {
		t.Run(fmt.Sprintf("tasks_%d", count), func(t *testing.T) {
			key := fmt.Sprintf("atomic-batch-%d-%d", count, time.Now().UnixNano())
			sub := buildSyntheticSubmission(t, key, count, 0)

			accepted, err := store.CreateJob(ctx, sub)
			if err != nil {
				t.Fatalf("CreateJob(%d) failed: %v", count, err)
			}
			if accepted.JobID != sub.ID {
				t.Fatalf("JobID = %s, want %s", accepted.JobID, sub.ID)
			}
			if accepted.IdempotencyKey != key {
				t.Fatalf("IdempotencyKey = %q, want %q", accepted.IdempotencyKey, key)
			}
			if accepted.Status != domain.JobStatusQueued {
				t.Fatalf("Status = %q, want queued", accepted.Status)
			}
			if accepted.TaskCount != count {
				t.Fatalf("TaskCount = %d, want %d", accepted.TaskCount, count)
			}
			if accepted.Deduplicated {
				t.Fatal("expected Deduplicated == false on initial create")
			}
			if accepted.CreatedAt.IsZero() {
				t.Fatal("expected non-zero CreatedAt")
			}

			// Independent SQL verification against PostgreSQL.
			conn, err := pgx.Connect(ctx, dsn)
			if err != nil {
				t.Fatalf("pgx.Connect: %v", err)
			}
			defer conn.Close(context.Background())

			var dbJobs int64
			var dbHash []byte
			if err := conn.QueryRow(ctx, `
				SELECT count(*), coalesce(max(request_hash), ''::bytea)
				FROM flowcore.jobs
				WHERE id = $1 AND idempotency_key = $2
			`, accepted.JobID.String(), key).Scan(&dbJobs, &dbHash); err != nil {
				t.Fatalf("verify flowcore.jobs: %v", err)
			}
			if dbJobs != 1 {
				t.Fatalf("flowcore.jobs count = %d, want 1", dbJobs)
			}
			if !bytes.Equal(dbHash, sub.RequestHash[:]) {
				t.Fatalf("stored request_hash mismatch: got %x, want %x", dbHash, sub.RequestHash)
			}

			var dbTasks, dbQueued, dbDefaultsValid int64
			if err := conn.QueryRow(ctx, `
				SELECT
					count(*),
					count(*) FILTER (WHERE status = 'queued'),
					count(*) FILTER (
						WHERE status = 'queued'
						  AND attempt_count = 0
						  AND max_attempts = 3
						  AND next_run_at IS NOT NULL
						  AND lease_token IS NULL
						  AND lease_expires_at IS NULL
						  AND finished_at IS NULL
					)
				FROM flowcore.tasks
				WHERE job_id = $1
			`, accepted.JobID.String()).Scan(&dbTasks, &dbQueued, &dbDefaultsValid); err != nil {
				t.Fatalf("verify flowcore.tasks: %v", err)
			}
			if dbTasks != int64(count) || dbQueued != int64(count) || dbDefaultsValid != int64(count) {
				t.Fatalf("task verification mismatch: total=%d queued=%d valid=%d, want %d", dbTasks, dbQueued, dbDefaultsValid, count)
			}
		})
	}
}

func TestPhase03_CreateJobRollbackOnTaskBatchConstraintFailure(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	t.Run("duplicate_task_id_in_batch_rolls_back_job", func(t *testing.T) {
		key := "rollback-dup-task-id"
		sub := buildSyntheticSubmission(t, key, 100, 0)
		// Force PK violation (23505) on the 50th task after flowcore.jobs INSERT succeeds.
		sub.Tasks[49].ID = sub.Tasks[0].ID

		if _, err := store.CreateJob(ctx, sub); err == nil {
			t.Fatal("expected duplicate task id in batch to fail")
		}

		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 0 {
			t.Fatalf("expected 0 job rows after batch failure, got %d", got)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, sub.ID.String()); got != 0 {
			t.Fatalf("expected 0 task rows after batch failure, got %d", got)
		}
	})

	t.Run("oversized_jsonb_payload_constraint_rolls_back_job", func(t *testing.T) {
		key := "rollback-payload-check-23514"
		sub := buildSyntheticSubmission(t, key, 100, 0)
		// Exceed PostgreSQL CHECK (octet_length(payload::text) <= 65536) inside batch insert.
		sub.Tasks[75].CanonicalPayload = []byte(fmt.Sprintf(`{"big":%q}`, strings.Repeat("x", 65530)))

		_, err := store.CreateJob(ctx, sub)
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected domain.ErrValidation on CHECK 23514, got %v", err)
		}
		if postgres.ReasonOf(err) != "" {
			t.Fatalf("expected empty ReasonOf for constraint violation, got %q", postgres.ReasonOf(err))
		}

		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 0 {
			t.Fatalf("expected 0 job rows after CHECK failure, got %d", got)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, sub.ID.String()); got != 0 {
			t.Fatalf("expected 0 task rows after CHECK failure, got %d", got)
		}

		// Subsequent valid submission with the same key must succeed cleanly.
		validSub := buildSyntheticSubmission(t, key, 10, 0)
		accepted, err := store.CreateJob(ctx, validSub)
		if err != nil || accepted.Deduplicated {
			t.Fatalf("expected fresh create after rollback, got accepted=%+v err=%v", accepted, err)
		}
	})

	t.Run("invalid_json_cast_22P02_rolls_back_job", func(t *testing.T) {
		key := "rollback-invalid-json-22P02"
		sub := buildSyntheticSubmission(t, key, 20, 0)
		sub.Tasks[10].CanonicalPayload = []byte("{not-json-secret-text")

		_, err := store.CreateJob(ctx, sub)
		if !errors.Is(err, domain.ErrValidation) {
			t.Fatalf("expected domain.ErrValidation on 22P02, got %v", err)
		}
		if strings.Contains(err.Error(), "not-json-secret-text") {
			t.Fatalf("error leaked payload text: %v", err)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 0 {
			t.Fatalf("expected 0 job rows after 22P02 failure, got %d", got)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, sub.ID.String()); got != 0 {
			t.Fatalf("expected 0 task rows after 22P02 failure, got %d", got)
		}
	})
}

func TestPhase03_DatabaseOutageBeforeAndDuringCreateJobAndRecovery(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	_, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)

	proxy := newTCPFaultProxy(t, targetAddrFromDSN(t, dsn))
	proxiedDSN := withHostPortInURL(t, dsn, proxy.Addr())

	cfg := newTestConfig(proxiedDSN)
	cfg.MaxConns = 4
	cfg.ConnectTimeout = 1 * time.Second
	cfg.HealthTimeout = 1 * time.Second
	cfg.QueryTimeout = 2 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()

	if err := store.CheckReadiness(ctx); err != nil {
		t.Fatalf("initial CheckReadiness: %v", err)
	}

	// 1. Outage BEFORE CreateJob.
	proxy.Break()
	beforeSub := buildSyntheticSubmission(t, "outage-before-create", 50, 0)
	_, err = store.CreateJob(ctx, beforeSub)
	if err == nil {
		t.Fatal("expected CreateJob to fail during DB outage")
	}
	reason := postgres.ReasonOf(err)
	if reason != postgres.ReasonDatabaseUnavailable && reason != postgres.ReasonDatabaseTimeout {
		t.Fatalf("before-outage ReasonOf = %q, want database_unavailable or database_timeout (err=%v)", reason, err)
	}

	if err := proxy.Resume(); err != nil {
		t.Fatalf("proxy.Resume after before-outage: %v", err)
	}
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, beforeSub.IdempotencyKey); got != 0 {
		t.Fatalf("expected 0 job rows after before-outage, got %d", got)
	}
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, beforeSub.ID.String()); got != 0 {
		t.Fatalf("expected 0 task rows after before-outage, got %d", got)
	}

	// Verify pool recovers automatically and creates the job.
	acceptedBefore, err := store.CreateJob(ctx, beforeSub)
	if err != nil || acceptedBefore.Deduplicated || acceptedBefore.TaskCount != 50 {
		t.Fatalf("post-outage CreateJob failed: accepted=%+v err=%v", acceptedBefore, err)
	}

	// 2. Interruption DURING CreateJob (between insertJobSQL and batchInsertTasksSQL).
	// Hold EXCLUSIVE lock on flowcore.tasks on a direct connection so insertJobSQL
	// succeeds inside CreateJob's transaction and batchInsertTasksSQL blocks mid-tx.
	lockConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect lockConn: %v", err)
	}
	defer lockConn.Close(context.Background())

	lockTx, err := lockConn.Begin(ctx)
	if err != nil {
		t.Fatalf("lockConn.Begin: %v", err)
	}
	defer func() { _ = lockTx.Rollback(context.Background()) }()

	if _, err := lockTx.Exec(ctx, `LOCK TABLE flowcore.tasks IN EXCLUSIVE MODE`); err != nil {
		t.Fatalf("LOCK TABLE flowcore.tasks: %v", err)
	}

	midCfg := newTestConfig(proxiedDSN)
	midCfg.MaxConns = 4
	midCfg.ConnectTimeout = 1 * time.Second
	midCfg.HealthTimeout = 1 * time.Second
	midCfg.QueryTimeout = 10 * time.Second
	midStore, err := postgres.New(ctx, midCfg)
	if err != nil {
		t.Fatalf("postgres.New(midStore): %v", err)
	}
	defer midStore.Close()

	midSub := buildSyntheticSubmission(t, "outage-mid-tx-create", 100, 0)
	errCh := make(chan error, 1)
	go func() {
		_, createErr := midStore.CreateJob(ctx, midSub)
		errCh <- createErr
	}()

	monitorConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect monitorConn: %v", err)
	}
	defer monitorConn.Close(context.Background())

	// Wait until CreateJob's session is blocked on the relation lock on flowcore.tasks.
	// Query pg_stat_activity on an autocommit connection because PostgreSQL snapshots
	// pg_stat_activity once per open transaction (lockTx would otherwise see a stale view).
	deadline := time.Now().Add(5 * time.Second)
	var waiting bool
	for time.Now().Before(deadline) {
		select {
		case earlyErr := <-errCh:
			t.Fatalf("CreateJob exited early before reaching blocked batchInsertTasksSQL: %v", earlyErr)
		default:
		}
		var cnt int64
		if qErr := monitorConn.QueryRow(ctx, `
			SELECT count(*)
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND application_name = 'flowcore'
			  AND wait_event_type = 'Lock'
			  AND state = 'active'
		`).Scan(&cnt); qErr == nil && cnt >= 1 {
			waiting = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !waiting {
		st := midStore.Stats()
		rows, _ := monitorConn.Query(ctx, `
			SELECT pid, coalesce(datname,''), coalesce(application_name,''), coalesce(state,''), coalesce(wait_event_type,''), coalesce(wait_event,''), coalesce(query,'')
			FROM pg_stat_activity
			WHERE datname = current_database()
		`)
		var info []string
		if rows != nil {
			for rows.Next() {
				var pid int32
				var dn, app, stStr, wet, we, q string
				_ = rows.Scan(&pid, &dn, &app, &stStr, &wet, &we, &q)
				info = append(info, fmt.Sprintf("pid=%d db=%q app=%q state=%q wet=%q we=%q q=%q", pid, dn, app, stStr, wet, we, q))
			}
			rows.Close()
		}
		_ = lockTx.Rollback(ctx)
		t.Fatalf("CreateJob did not reach blocked state in 5s; midStore.Stats=%+v\npg_stat_activity:\n%s", st, strings.Join(info, "\n"))
	}

	// Cut TCP connections mid-transaction!
	proxy.Break()

	midErr := <-errCh
	if midErr == nil {
		t.Fatal("expected mid-transaction CreateJob to fail when TCP proxy broke")
	}
	midReason := postgres.ReasonOf(midErr)
	if midReason != postgres.ReasonDatabaseUnavailable && midReason != postgres.ReasonDatabaseTimeout {
		t.Fatalf("mid-tx ReasonOf = %q, want database_unavailable or database_timeout (err=%v)", midReason, midErr)
	}

	if err := lockTx.Rollback(ctx); err != nil {
		t.Fatalf("lockTx.Rollback: %v", err)
	}
	if err := proxy.Resume(); err != nil {
		t.Fatalf("proxy.Resume after mid-tx break: %v", err)
	}

	// Confirm PostgreSQL rolled back the uncommitted job insert cleanly.
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, midSub.IdempotencyKey); got != 0 {
		t.Fatalf("expected 0 job rows after mid-tx break, got %d", got)
	}
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, midSub.ID.String()); got != 0 {
		t.Fatalf("expected 0 task rows after mid-tx break, got %d", got)
	}

	// Confirm midStore pool recovers automatically without recreating Store.
	var recovered bool
	var lastErr error
	recDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(recDeadline) {
		if lastErr = midStore.CheckReadiness(ctx); lastErr == nil {
			recovered = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !recovered {
		t.Fatalf("midStore did not recover automatically after proxy resume: %v", lastErr)
	}

	acceptedMid, err := midStore.CreateJob(ctx, midSub)
	if err != nil || acceptedMid.Deduplicated || acceptedMid.TaskCount != 100 {
		t.Fatalf("post-recovery midStore.CreateJob failed: accepted=%+v err=%v", acceptedMid, err)
	}
}

func TestPhase03_ContextCancellationStopsCreateJobAndReadsCleanly(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Pre-canceled context on CreateJob, GetJobProgress, ListJobTasks.
	canceledCtx, cancelNow := context.WithCancel(ctx)
	cancelNow()

	subPre := buildSyntheticSubmission(t, "pre-canceled-job", 10, 0)
	if _, err := store.CreateJob(canceledCtx, subPre); err == nil || postgres.ReasonOf(err) != postgres.ReasonDatabaseUnavailable {
		t.Fatalf("pre-canceled CreateJob = %v (reason=%q), want database_unavailable", err, postgres.ReasonOf(err))
	}
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, subPre.IdempotencyKey); got != 0 {
		t.Fatalf("expected 0 job rows for pre-canceled CreateJob, got %d", got)
	}

	if _, err := store.GetJobProgress(canceledCtx, subPre.ID); err == nil || postgres.ReasonOf(err) != postgres.ReasonDatabaseUnavailable {
		t.Fatalf("pre-canceled GetJobProgress = %v (reason=%q), want database_unavailable", err, postgres.ReasonOf(err))
	}
	if _, err := store.ListJobTasks(canceledCtx, domain.TaskListQuery{JobID: subPre.ID, Limit: 50}); err == nil || postgres.ReasonOf(err) != postgres.ReasonDatabaseUnavailable {
		t.Fatalf("pre-canceled ListJobTasks = %v (reason=%q), want database_unavailable", err, postgres.ReasonOf(err))
	}

	// In-flight context cancellation while CreateJob is blocked on flowcore.tasks table lock.
	lockConn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer lockConn.Close(context.Background())

	lockTx, err := lockConn.Begin(ctx)
	if err != nil {
		t.Fatalf("lockConn.Begin: %v", err)
	}
	defer func() { _ = lockTx.Rollback(context.Background()) }()
	if _, err := lockTx.Exec(ctx, `LOCK TABLE flowcore.tasks IN EXCLUSIVE MODE`); err != nil {
		t.Fatalf("LOCK TABLE flowcore.tasks: %v", err)
	}

	inFlightCtx, cancelInFlight := context.WithCancel(ctx)
	go func() {
		time.Sleep(120 * time.Millisecond)
		cancelInFlight()
	}()

	subInFlight := buildSyntheticSubmission(t, "inflight-canceled-job", 25, 0)
	start := time.Now()
	_, err = store.CreateJob(inFlightCtx, subInFlight)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected in-flight canceled CreateJob to fail")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("in-flight canceled CreateJob took %s, expected prompt cancellation", elapsed)
	}
	reason := postgres.ReasonOf(err)
	if reason != postgres.ReasonDatabaseUnavailable && reason != postgres.ReasonDatabaseTimeout {
		t.Fatalf("in-flight canceled ReasonOf = %q, want database_unavailable or database_timeout (err=%v)", reason, err)
	}

	if err := lockTx.Rollback(ctx); err != nil {
		t.Fatalf("lockTx.Rollback: %v", err)
	}
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, subInFlight.IdempotencyKey); got != 0 {
		t.Fatalf("expected 0 job rows after canceled CreateJob, got %d", got)
	}
	if err := store.Ping(ctx); err != nil {
		t.Fatalf("store.Ping failed after canceled CreateJob: %v", err)
	}
}

func TestPhase03_IdempotencyNormalizationAndConflict(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	limits := config.DefaultLimitsConfig()
	const key = "idem-equiv-and-conflict-key"

	// Initial submission: omitted max_attempts (defaults to 3) & omitted payload (defaults to {}).
	sub1, err := domain.NormalizeAndValidateSubmission(domain.RawJobSubmission{
		IdempotencyKey: key,
		Tasks: []domain.RawTaskInput{
			{Type: "email.send", Payload: []byte(`{"b":2,"a":{"z":true,"y":[1,2]}}`)},
			{Type: "noop.ping"},
		},
	}, limits)
	if err != nil {
		t.Fatalf("NormalizeAndValidateSubmission sub1: %v", err)
	}

	created, err := store.CreateJob(ctx, sub1)
	if err != nil {
		t.Fatalf("CreateJob sub1: %v", err)
	}
	if created.Deduplicated || created.TaskCount != 2 {
		t.Fatalf("unexpected created result: %+v", created)
	}

	// Equivalent submission: reordered JSON keys, whitespace, explicit max_attempts=3, explicit payload={}.
	explicitThree := int32(3)
	subEquiv, err := domain.NormalizeAndValidateSubmission(domain.RawJobSubmission{
		IdempotencyKey: "  " + key + "  ",
		Tasks: []domain.RawTaskInput{
			{
				Type:        "email.send",
				Payload:     []byte(" \n\t { \"a\" : { \"y\" : [ 1 , 2 ] , \"z\" : true } , \"b\" : 2 } "),
				MaxAttempts: &explicitThree,
			},
			{
				Type:        "noop.ping",
				Payload:     []byte(" { } "),
				MaxAttempts: &explicitThree,
			},
		},
	}, limits)
	if err != nil {
		t.Fatalf("NormalizeAndValidateSubmission subEquiv: %v", err)
	}

	replayed, err := store.CreateJob(ctx, subEquiv)
	if err != nil {
		t.Fatalf("CreateJob subEquiv: %v", err)
	}
	if !replayed.Deduplicated || replayed.JobID != created.JobID || replayed.TaskCount != 2 {
		t.Fatalf("expected deduplicated replay with JobID=%s, got %+v", created.JobID, replayed)
	}

	// Conflicting cases: differing payload, differing task order, differing max_attempts, differing task count.
	conflicts := []struct {
		name  string
		tasks []domain.RawTaskInput
	}{
		{
			name: "differing_payload",
			tasks: []domain.RawTaskInput{
				{Type: "email.send", Payload: []byte(`{"b":999,"a":{"z":true,"y":[1,2]}}`)},
				{Type: "noop.ping"},
			},
		},
		{
			name: "differing_task_order",
			tasks: []domain.RawTaskInput{
				{Type: "noop.ping"},
				{Type: "email.send", Payload: []byte(`{"b":2,"a":{"z":true,"y":[1,2]}}`)},
			},
		},
		{
			name: "differing_max_attempts",
			tasks: []domain.RawTaskInput{
				{Type: "email.send", Payload: []byte(`{"b":2,"a":{"z":true,"y":[1,2]}}`), MaxAttempts: func() *int32 { v := int32(4); return &v }()},
				{Type: "noop.ping"},
			},
		},
	}

	for _, tc := range conflicts {
		t.Run(tc.name, func(t *testing.T) {
			subConflict, err := domain.NormalizeAndValidateSubmission(domain.RawJobSubmission{
				IdempotencyKey: key,
				Tasks:          tc.tasks,
			}, limits)
			if err != nil {
				t.Fatalf("NormalizeAndValidateSubmission(%s): %v", tc.name, err)
			}
			_, err = store.CreateJob(ctx, subConflict)
			if !errors.Is(err, postgres.ErrIdempotencyConflict) {
				t.Fatalf("%s: got err=%v, want ErrIdempotencyConflict", tc.name, err)
			}
			if postgres.ReasonOf(err) != "" {
				t.Fatalf("%s: ReasonOf=%q, want empty", tc.name, postgres.ReasonOf(err))
			}
		})
	}

	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 1 {
		t.Fatalf("expected 1 job row after replay and conflicts, got %d", got)
	}
	if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, created.JobID.String()); got != 2 {
		t.Fatalf("expected 2 task rows after replay and conflicts, got %d", got)
	}
}

func TestPhase03_ConcurrencyIdenticalConflictingAndIndependent(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 10)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("16_identical_concurrent", func(t *testing.T) {
		const workers = 16
		const key = "conc-identical-16"

		subs := make([]domain.JobSubmission, workers)
		for i := 0; i < workers; i++ {
			subs[i] = buildSyntheticSubmission(t, key, 25, 0)
		}

		gate := make(chan struct{})
		results := make([]domain.AcceptedJob, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-gate
				results[idx], errs[idx] = store.CreateJob(ctx, subs[idx])
			}(i)
		}
		close(gate)
		wg.Wait()

		var createdCount, dedupCount int
		var canonicalJobID domain.UUID
		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d failed: %v", i, errs[i])
			}
			if canonicalJobID.IsZero() {
				canonicalJobID = results[i].JobID
			} else if results[i].JobID != canonicalJobID {
				t.Fatalf("worker %d JobID = %s, want %s", i, results[i].JobID, canonicalJobID)
			}
			if results[i].Deduplicated {
				dedupCount++
			} else {
				createdCount++
			}
		}
		if createdCount != 1 || dedupCount != workers-1 {
			t.Fatalf("created=%d dedup=%d, want (1, %d)", createdCount, dedupCount, workers-1)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 1 {
			t.Fatalf("DB job rows = %d, want 1", got)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, canonicalJobID.String()); got != 25 {
			t.Fatalf("DB task rows = %d, want 25", got)
		}
	})

	t.Run("16_conflicting_concurrent", func(t *testing.T) {
		const workers = 16
		const key = "conc-conflicting-16"

		subs := make([]domain.JobSubmission, workers)
		for i := 0; i < workers; i++ {
			subs[i] = buildSyntheticSubmission(t, key, 10, i*100)
		}

		gate := make(chan struct{})
		results := make([]domain.AcceptedJob, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-gate
				results[idx], errs[idx] = store.CreateJob(ctx, subs[idx])
			}(i)
		}
		close(gate)
		wg.Wait()

		var createdCount, conflictCount int
		var winnerID domain.UUID
		for i := 0; i < workers; i++ {
			if errs[i] == nil {
				if results[i].Deduplicated {
					t.Fatalf("worker %d unexpectedly deduplicated distinct payload", i)
				}
				createdCount++
				winnerID = results[i].JobID
			} else if errors.Is(errs[i], postgres.ErrIdempotencyConflict) {
				conflictCount++
			} else {
				t.Fatalf("worker %d unexpected err: %v", i, errs[i])
			}
		}
		if createdCount != 1 || conflictCount != workers-1 {
			t.Fatalf("created=%d conflict=%d, want (1, %d)", createdCount, conflictCount, workers-1)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = $1`, key); got != 1 {
			t.Fatalf("DB job rows = %d, want 1", got)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE job_id = $1`, winnerID.String()); got != 10 {
			t.Fatalf("DB task rows = %d, want 10", got)
		}
	})

	t.Run("20_independent_concurrent", func(t *testing.T) {
		const workers = 20
		subs := make([]domain.JobSubmission, workers)
		for i := 0; i < workers; i++ {
			subs[i] = buildSyntheticSubmission(t, fmt.Sprintf("conc-indep-%d", i), 15, i*100)
		}

		gate := make(chan struct{})
		results := make([]domain.AcceptedJob, workers)
		errs := make([]error, workers)
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-gate
				results[idx], errs[idx] = store.CreateJob(ctx, subs[idx])
			}(i)
		}
		close(gate)
		wg.Wait()

		seen := make(map[domain.UUID]struct{}, workers)
		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d failed: %v", i, errs[i])
			}
			if results[i].Deduplicated {
				t.Fatalf("worker %d unexpectedly deduplicated", i)
			}
			if _, dup := seen[results[i].JobID]; dup {
				t.Fatalf("duplicate JobID %s across independent workers", results[i].JobID)
			}
			seen[results[i].JobID] = struct{}{}
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.jobs WHERE idempotency_key LIKE 'conc-indep-%'`); got != workers {
			t.Fatalf("DB independent jobs = %d, want %d", got, workers)
		}
		if got := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks t JOIN flowcore.jobs j ON j.id = t.job_id WHERE j.idempotency_key LIKE 'conc-indep-%'`); got != workers*15 {
			t.Fatalf("DB independent tasks = %d, want %d", got, workers*15)
		}
	})
}

func TestPhase03_GetJobProgressMixedStatesAndConstraints(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Unknown job returns ErrJobNotFound.
	missingID, _ := domain.NewUUIDv7()
	if _, err := store.GetJobProgress(ctx, missingID); !errors.Is(err, postgres.ErrJobNotFound) {
		t.Fatalf("GetJobProgress(unknown) = %v, want ErrJobNotFound", err)
	}

	// Helper to transition a task ID in PostgreSQL obeying every schema CHECK & FK constraint.
	transitionTask := func(taskID string, target domain.TaskState) {
		t.Helper()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect for transition: %v", err)
		}
		defer conn.Close(context.Background())

		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()

		tok, _ := domain.NewUUIDv4()
		switch target {
		case domain.TaskStateRunning:
			if _, err := tx.Exec(ctx, `
				INSERT INTO flowcore.task_attempts(task_id, attempt_number, token, worker_id, outcome)
				VALUES ($1, 1, $2, 'worker-it-1', 'running')
			`, taskID, tok.String()); err != nil {
				t.Fatalf("insert running attempt: %v", err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE flowcore.tasks
				SET status = 'running',
				    attempt_count = 1,
				    next_run_at = NULL,
				    lease_token = $2,
				    lease_expires_at = clock_timestamp() + interval '30 seconds'
				WHERE id = $1
			`, taskID, tok.String()); err != nil {
				t.Fatalf("update task running: %v", err)
			}
		case domain.TaskStateRetryWait:
			if _, err := tx.Exec(ctx, `
				INSERT INTO flowcore.task_attempts(task_id, attempt_number, token, worker_id, outcome, started_at, finished_at)
				VALUES ($1, 1, $2, 'worker-it-1', 'retryable_failure', clock_timestamp(), clock_timestamp())
			`, taskID, tok.String()); err != nil {
				t.Fatalf("insert retryable_failure attempt: %v", err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE flowcore.tasks
				SET status = 'retry_wait',
				    attempt_count = 1,
				    next_run_at = clock_timestamp() + interval '10 seconds',
				    lease_token = NULL,
				    lease_expires_at = NULL
				WHERE id = $1
			`, taskID); err != nil {
				t.Fatalf("update task retry_wait: %v", err)
			}
		case domain.TaskStateSucceeded:
			if _, err := tx.Exec(ctx, `
				INSERT INTO flowcore.task_attempts(task_id, attempt_number, token, worker_id, outcome, started_at, finished_at)
				VALUES ($1, 1, $2, 'worker-it-1', 'succeeded', clock_timestamp(), clock_timestamp())
			`, taskID, tok.String()); err != nil {
				t.Fatalf("insert succeeded attempt: %v", err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE flowcore.tasks
				SET status = 'succeeded',
				    attempt_count = 1,
				    next_run_at = NULL,
				    lease_token = NULL,
				    lease_expires_at = NULL,
				    finished_at = GREATEST(created_at, clock_timestamp())
				WHERE id = $1
			`, taskID); err != nil {
				t.Fatalf("update task succeeded: %v", err)
			}
		case domain.TaskStateFailed:
			if _, err := tx.Exec(ctx, `
				INSERT INTO flowcore.task_attempts(task_id, attempt_number, token, worker_id, outcome, started_at, finished_at)
				VALUES ($1, 1, $2, 'worker-it-1', 'permanent_failure', clock_timestamp(), clock_timestamp())
			`, taskID, tok.String()); err != nil {
				t.Fatalf("insert failed attempt: %v", err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE flowcore.tasks
				SET status = 'failed',
				    attempt_count = 1,
				    next_run_at = NULL,
				    lease_token = NULL,
				    lease_expires_at = NULL,
				    finished_at = GREATEST(created_at, clock_timestamp())
				WHERE id = $1
			`, taskID); err != nil {
				t.Fatalf("update task failed: %v", err)
			}
		}

		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit transition(%s): %v", target, err)
		}
	}

	assertProgress := func(jobID domain.UUID, wantStatus domain.JobStatus, wantCounts domain.TaskCounts, wantPct float64) {
		t.Helper()
		prog, err := store.GetJobProgress(ctx, jobID)
		if err != nil {
			t.Fatalf("GetJobProgress: %v", err)
		}
		if prog.Status != wantStatus || prog.Counts != wantCounts || prog.ProgressPercent != wantPct {
			t.Fatalf("got status=%q counts=%+v pct=%v, want status=%q counts=%+v pct=%v",
				prog.Status, prog.Counts, prog.ProgressPercent, wantStatus, wantCounts, wantPct)
		}
		if err := domain.ValidateTaskCounts(prog.Counts); err != nil {
			t.Fatalf("ValidateTaskCounts failed: %v", err)
		}
	}

	// Job 1: transition through queued -> running (mixed all 5 states) -> partially_failed.
	sub1 := buildSyntheticSubmission(t, "progress-mixed-1", 10, 0)
	if _, err := store.CreateJob(ctx, sub1); err != nil {
		t.Fatalf("CreateJob sub1: %v", err)
	}
	assertProgress(sub1.ID, domain.JobStatusQueued, domain.TaskCounts{Total: 10, Queued: 10}, 0)

	// Mix: 2 queued, 2 running, 1 retry_wait, 3 succeeded, 2 failed.
	transitionTask(sub1.Tasks[0].ID.String(), domain.TaskStateRunning)
	transitionTask(sub1.Tasks[1].ID.String(), domain.TaskStateRunning)
	transitionTask(sub1.Tasks[2].ID.String(), domain.TaskStateRetryWait)
	transitionTask(sub1.Tasks[3].ID.String(), domain.TaskStateSucceeded)
	transitionTask(sub1.Tasks[4].ID.String(), domain.TaskStateSucceeded)
	transitionTask(sub1.Tasks[5].ID.String(), domain.TaskStateSucceeded)
	transitionTask(sub1.Tasks[6].ID.String(), domain.TaskStateFailed)
	transitionTask(sub1.Tasks[7].ID.String(), domain.TaskStateFailed)
	assertProgress(sub1.ID, domain.JobStatusRunning, domain.TaskCounts{
		Total: 10, Queued: 2, Running: 2, RetryWait: 1, Succeeded: 3, Failed: 2,
	}, 50)

	// Complete remaining tasks -> partially_failed (6 succeeded, 4 failed).
	finishRunningToSucceeded := func(taskID string) {
		t.Helper()
		conn, err := pgx.Connect(ctx, dsn)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		defer conn.Close(context.Background())
		tx, err := conn.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin: %v", err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(ctx, `
			UPDATE flowcore.task_attempts
			SET outcome = 'succeeded', finished_at = GREATEST(started_at, clock_timestamp())
			WHERE task_id = $1 AND attempt_number = 1
		`, taskID); err != nil {
			t.Fatalf("finish running attempt: %v", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE flowcore.tasks
			SET status = 'succeeded', next_run_at = NULL, lease_token = NULL, lease_expires_at = NULL, finished_at = GREATEST(created_at, clock_timestamp())
			WHERE id = $1
		`, taskID); err != nil {
			t.Fatalf("finish running task: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("commit finish running: %v", err)
		}
	}
	finishRunningToSucceeded(sub1.Tasks[0].ID.String())
	finishRunningToSucceeded(sub1.Tasks[1].ID.String())

	// Transition retry_wait task to succeeded via attempt_number=2.
	tok2, _ := domain.NewUUIDv4()
	execOnDB(t, dsn, `
		INSERT INTO flowcore.task_attempts(task_id, attempt_number, token, worker_id, outcome, started_at, finished_at)
		VALUES ($1, 2, $2, 'worker-it-2', 'succeeded', clock_timestamp(), clock_timestamp())
	`, sub1.Tasks[2].ID.String(), tok2.String())
	execOnDB(t, dsn, `
		UPDATE flowcore.tasks
		SET status = 'succeeded', attempt_count = 2, next_run_at = NULL, finished_at = GREATEST(created_at, clock_timestamp())
		WHERE id = $1
	`, sub1.Tasks[2].ID.String())

	transitionTask(sub1.Tasks[8].ID.String(), domain.TaskStateFailed)
	transitionTask(sub1.Tasks[9].ID.String(), domain.TaskStateFailed)
	assertProgress(sub1.ID, domain.JobStatusPartiallyFailed, domain.TaskCounts{
		Total: 10, Succeeded: 6, Failed: 4,
	}, 100)

	// Job 2: all succeeded -> JobStatusSucceeded.
	sub2 := buildSyntheticSubmission(t, "progress-all-succeeded", 3, 0)
	if _, err := store.CreateJob(ctx, sub2); err != nil {
		t.Fatalf("CreateJob sub2: %v", err)
	}
	for _, ts := range sub2.Tasks {
		transitionTask(ts.ID.String(), domain.TaskStateSucceeded)
	}
	assertProgress(sub2.ID, domain.JobStatusSucceeded, domain.TaskCounts{Total: 3, Succeeded: 3}, 100)

	// Job 3: all failed -> JobStatusFailed.
	sub3 := buildSyntheticSubmission(t, "progress-all-failed", 3, 0)
	if _, err := store.CreateJob(ctx, sub3); err != nil {
		t.Fatalf("CreateJob sub3: %v", err)
	}
	for _, ts := range sub3.Tasks {
		transitionTask(ts.ID.String(), domain.TaskStateFailed)
	}
	assertProgress(sub3.ID, domain.JobStatusFailed, domain.TaskCounts{Total: 3, Failed: 3}, 100)
}

func TestPhase03_ListJobTasksPaginationAndStatusFilter(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Unknown job returns ErrJobNotFound.
	missingID, _ := domain.NewUUIDv7()
	if _, err := store.ListJobTasks(ctx, domain.TaskListQuery{JobID: missingID, Limit: 200}); !errors.Is(err, postgres.ErrJobNotFound) {
		t.Fatalf("ListJobTasks(unknown) = %v, want ErrJobNotFound", err)
	}

	sub := buildSyntheticSubmission(t, "list-1000-tasks", 1000, 0)
	if _, err := store.CreateJob(ctx, sub); err != nil {
		t.Fatalf("CreateJob(1000): %v", err)
	}

	// Paginate all 1,000 tasks at Limit=200 (5 pages).
	var allIDs []domain.UUID
	var cursor *domain.UUID
	pages := 0
	for {
		page, err := store.ListJobTasks(ctx, domain.TaskListQuery{
			JobID:  sub.ID,
			Cursor: cursor,
			Limit:  200,
		})
		if err != nil {
			t.Fatalf("ListJobTasks page %d: %v", pages+1, err)
		}
		if page.JobID != sub.ID {
			t.Fatalf("page %d JobID = %s, want %s", pages+1, page.JobID, sub.ID)
		}
		if len(page.Tasks) != 200 {
			t.Fatalf("page %d len = %d, want 200", pages+1, len(page.Tasks))
		}
		for _, item := range page.Tasks {
			if len(allIDs) > 0 {
				prev := allIDs[len(allIDs)-1]
				if bytes.Compare(prev[:], item.ID[:]) >= 0 {
					t.Fatalf("non-ascending ID order: prev=%s curr=%s", prev, item.ID)
				}
			}
			allIDs = append(allIDs, item.ID)
		}
		pages++
		if !page.HasMore {
			if page.NextCursor != nil {
				t.Fatalf("page %d HasMore=false but NextCursor=%v", pages, page.NextCursor)
			}
			break
		}
		if page.NextCursor == nil {
			t.Fatalf("page %d HasMore=true but NextCursor=nil", pages)
		}
		cursor = page.NextCursor
	}
	if pages != 5 || len(allIDs) != 1000 {
		t.Fatalf("got pages=%d ids=%d, want (5, 1000)", pages, len(allIDs))
	}

	// Mark 5 tasks succeeded and verify ?status=succeeded filter + empty ?status=failed filter.
	for i := 0; i < 5; i++ {
		tok, _ := domain.NewUUIDv4()
		tid := sub.Tasks[i*100].ID.String()
		execOnDB(t, dsn, `
			INSERT INTO flowcore.task_attempts(task_id, attempt_number, token, worker_id, outcome, started_at, finished_at)
			VALUES ($1, 1, $2, 'worker-list-it', 'succeeded', clock_timestamp(), clock_timestamp())
		`, tid, tok.String())
		execOnDB(t, dsn, `
			UPDATE flowcore.tasks
			SET status = 'succeeded', attempt_count = 1, next_run_at = NULL, finished_at = GREATEST(created_at, clock_timestamp())
			WHERE id = $1
		`, tid)
	}

	succeededState := domain.TaskStateSucceeded
	p1, err := store.ListJobTasks(ctx, domain.TaskListQuery{JobID: sub.ID, Status: &succeededState, Limit: 3})
	if err != nil {
		t.Fatalf("ListJobTasks(status=succeeded, page 1): %v", err)
	}
	if len(p1.Tasks) != 3 || !p1.HasMore || p1.NextCursor == nil {
		t.Fatalf("unexpected filtered page 1: len=%d hasMore=%v cursor=%v", len(p1.Tasks), p1.HasMore, p1.NextCursor)
	}
	p2, err := store.ListJobTasks(ctx, domain.TaskListQuery{JobID: sub.ID, Status: &succeededState, Cursor: p1.NextCursor, Limit: 3})
	if err != nil {
		t.Fatalf("ListJobTasks(status=succeeded, page 2): %v", err)
	}
	if len(p2.Tasks) != 2 || p2.HasMore || p2.NextCursor != nil {
		t.Fatalf("unexpected filtered page 2: len=%d hasMore=%v cursor=%v", len(p2.Tasks), p2.HasMore, p2.NextCursor)
	}

	failedState := domain.TaskStateFailed
	pEmpty, err := store.ListJobTasks(ctx, domain.TaskListQuery{JobID: sub.ID, Status: &failedState, Limit: 200})
	if err != nil {
		t.Fatalf("ListJobTasks(status=failed): %v", err)
	}
	if pEmpty.Tasks == nil || len(pEmpty.Tasks) != 0 || pEmpty.HasMore || pEmpty.NextCursor != nil {
		t.Fatalf("expected non-nil empty slice for zero-match filter, got %+v", pEmpty)
	}
}

func TestPhase03_ExplainAnalyzeQueryPlans(t *testing.T) {
	store, _, dsn := setupMigratedStore(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Seed 2 jobs of 1,000 tasks each so planner statistics reflect realistic multi-job volume.
	sub1 := buildSyntheticSubmission(t, "explain-job-1", 1000, 0)
	if _, err := store.CreateJob(ctx, sub1); err != nil {
		t.Fatalf("CreateJob sub1: %v", err)
	}
	sub2 := buildSyntheticSubmission(t, "explain-job-2", 1000, 1000)
	if _, err := store.CreateJob(ctx, sub2); err != nil {
		t.Fatalf("CreateJob sub2: %v", err)
	}

	execOnDB(t, dsn, `ANALYZE flowcore.jobs; ANALYZE flowcore.tasks;`)

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("pgx.Connect: %v", err)
	}
	defer conn.Close(context.Background())

	collectPlan := func(label string, query pgx.Rows) {
		t.Helper()
		defer query.Close()
		var lines []string
		for query.Next() {
			var line string
			if err := query.Scan(&line); err != nil {
				t.Fatalf("%s scan plan line: %v", label, err)
			}
			lines = append(lines, line)
		}
		if err := query.Err(); err != nil {
			t.Fatalf("%s rows err: %v", label, err)
		}
		if len(lines) == 0 {
			t.Fatalf("%s returned empty EXPLAIN ANALYZE plan", label)
		}
		t.Logf("=== EXPLAIN (ANALYZE, BUFFERS) %s ===\n%s", label, strings.Join(lines, "\n"))
	}

	// 1. CreateJob unnest batch insert (1,000 rows) inside rolled-back tx.
	subExplain := buildSyntheticSubmission(t, "explain-insert-1000", 1000, 2000)
	ids := make([]string, len(subExplain.Tasks))
	types := make([]string, len(subExplain.Tasks))
	payloads := make([]string, len(subExplain.Tasks))
	maxAtts := make([]int32, len(subExplain.Tasks))
	for i, ts := range subExplain.Tasks {
		ids[i] = ts.ID.String()
		types[i] = ts.Type
		payloads[i] = string(ts.CanonicalPayload)
		maxAtts[i] = ts.MaxAttempts
	}

	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin explain tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO flowcore.jobs (id, idempotency_key, request_hash) VALUES ($1, $2, $3)`,
		subExplain.ID.String(), subExplain.IdempotencyKey, subExplain.RequestHash[:]); err != nil {
		t.Fatalf("insert explain job: %v", err)
	}
	rows, err := tx.Query(ctx, `
		EXPLAIN (ANALYZE, BUFFERS)
		INSERT INTO flowcore.tasks (id, job_id, task_type, payload, max_attempts)
		SELECT t.id, $2, t.task_type, t.payload::jsonb, t.max_attempts
		FROM unnest($1::uuid[], $3::text[], $4::text[], $5::int4[])
		     AS t(id, task_type, payload, max_attempts)
	`, ids, subExplain.ID.String(), types, payloads, maxAtts)
	if err != nil {
		t.Fatalf("EXPLAIN CreateJob unnest: %v", err)
	}
	collectPlan("CreateJob_unnest_1000", rows)
	_ = tx.Rollback(ctx)

	// 2. GetJobProgress (1,000 rows).
	rows, err = conn.Query(ctx, `
		EXPLAIN (ANALYZE, BUFFERS)
		SELECT
			j.id,
			j.idempotency_key,
			j.created_at,
			COUNT(t.id)::bigint AS total_tasks,
			COUNT(*) FILTER (WHERE t.status = 'queued')::bigint AS queued_tasks,
			COUNT(*) FILTER (WHERE t.status = 'running')::bigint AS running_tasks,
			COUNT(*) FILTER (WHERE t.status = 'retry_wait')::bigint AS retry_wait_tasks,
			COUNT(*) FILTER (WHERE t.status = 'succeeded')::bigint AS succeeded_tasks,
			COUNT(*) FILTER (WHERE t.status = 'failed')::bigint AS failed_tasks
		FROM flowcore.jobs j
		LEFT JOIN flowcore.tasks t ON t.job_id = j.id
		WHERE j.id = $1
		GROUP BY j.id, j.idempotency_key, j.created_at
	`, sub1.ID.String())
	if err != nil {
		t.Fatalf("EXPLAIN GetJobProgress: %v", err)
	}
	collectPlan("GetJobProgress_1000", rows)

	// 3. ListJobTasks unfiltered (page 1 & cursor page 2, Merge Append over tasks_job_status_idx).
	rows, err = conn.Query(ctx, `
		EXPLAIN (ANALYZE, BUFFERS)
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM (
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'running' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'retry_wait' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'succeeded' ORDER BY id ASC LIMIT $2)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'failed' ORDER BY id ASC LIMIT $2)
		) AS job_tasks
		ORDER BY id ASC
		LIMIT $2
	`, sub2.ID.String(), 201)
	if err != nil {
		t.Fatalf("EXPLAIN ListJobTasks unfiltered page 1: %v", err)
	}
	collectPlan("ListJobTasks_unfiltered_page1", rows)

	rows, err = conn.Query(ctx, `
		EXPLAIN (ANALYZE, BUFFERS)
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM (
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'queued' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'running' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'retry_wait' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'succeeded' AND id > $2 ORDER BY id ASC LIMIT $3)
			UNION ALL
			(SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at FROM flowcore.tasks WHERE job_id = $1 AND status = 'failed' AND id > $2 ORDER BY id ASC LIMIT $3)
		) AS job_tasks
		ORDER BY id ASC
		LIMIT $3
	`, sub2.ID.String(), sub2.Tasks[199].ID.String(), 201)
	if err != nil {
		t.Fatalf("EXPLAIN ListJobTasks unfiltered page 2: %v", err)
	}
	collectPlan("ListJobTasks_unfiltered_page2_cursor", rows)

	// 4. ListJobTasks status-filtered.
	rows, err = conn.Query(ctx, `
		EXPLAIN (ANALYZE, BUFFERS)
		SELECT id, job_id, task_type, status, attempt_count, max_attempts, next_run_at, finished_at, created_at
		FROM flowcore.tasks
		WHERE job_id = $1 AND status = $2 AND id > $3
		ORDER BY id ASC
		LIMIT $4
	`, sub2.ID.String(), "queued", sub2.Tasks[199].ID.String(), 201)
	if err != nil {
		t.Fatalf("EXPLAIN ListJobTasks filtered: %v", err)
	}
	collectPlan("ListJobTasks_filtered_queued_cursor", rows)
}

func benchmarkAdminURL(b *testing.B) string {
	b.Helper()
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" {
		b.Fatal("FLOWCORE_INTEGRATION_TEST=1 is required")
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
		b.Fatal("FLOWCORE_DATABASE_URL or PGHOST/PGPORT/PGUSER/PGDATABASE must be set")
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

func BenchmarkPhase03StorePersistence(b *testing.B) {
	adminURL := benchmarkAdminURL(b)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	conn, err := connectAdmin(ctx, adminURL)
	if err != nil {
		b.Fatalf("connect admin db: %v", err)
	}
	dbName := fmt.Sprintf("flowcore_p3_bench_%d_%d", time.Now().UnixNano(), itSeq.Add(1))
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
	cfg.QueryTimeout = 15 * time.Second
	cfg.HealthTimeout = 2 * time.Second

	store, err := postgres.New(ctx, cfg)
	if err != nil {
		b.Fatalf("postgres.New: %v", err)
	}
	defer store.Close()
	if err := store.CheckReadiness(ctx); err != nil {
		b.Fatalf("warmup CheckReadiness: %v", err)
	}

	limits := config.DefaultLimitsConfig()
	makeSub := func(key string, count int) domain.JobSubmission {
		tasks := make([]domain.RawTaskInput, count)
		maxAtt := int32(3)
		for i := 0; i < count; i++ {
			tasks[i] = domain.RawTaskInput{
				Type:        "synthetic",
				Payload:     []byte(fmt.Sprintf(`{"seq":%d}`, i)),
				MaxAttempts: &maxAtt,
			}
		}
		sub, err := domain.NormalizeAndValidateSubmission(domain.RawJobSubmission{
			IdempotencyKey: key,
			Tasks:          tasks,
		}, limits)
		if err != nil {
			b.Fatalf("NormalizeAndValidateSubmission: %v", err)
		}
		return sub
	}

	reportMetrics := func(b *testing.B, samples []time.Duration, totalElapsed time.Duration, tasksPerOp int) {
		if len(samples) == 0 {
			return
		}
		slices.Sort(samples)
		p50 := samples[(len(samples)-1)*50/100]
		p95 := samples[(len(samples)-1)*95/100]
		p99 := samples[(len(samples)-1)*99/100]
		opsPerSec := float64(len(samples)) / totalElapsed.Seconds()
		b.ReportMetric(float64(p50.Microseconds())/1000.0, "p50_ms")
		b.ReportMetric(float64(p95.Microseconds())/1000.0, "p95_ms")
		b.ReportMetric(float64(p99.Microseconds())/1000.0, "p99_ms")
		b.ReportMetric(opsPerSec, "ops/s")
		if tasksPerOp > 0 {
			b.ReportMetric(opsPerSec*float64(tasksPerOp), "tasks/s")
		}
		st := store.Stats()
		b.Logf("Store.Stats: total=%d acquired=%d idle=%d max=%d empty_acq=%d canceled_acq=%d",
			st.TotalConns, st.AcquiredConns, st.IdleConns, st.MaxConns, st.EmptyAcquireCount, st.CanceledAcquireCount)
	}

	var benchSeq atomic.Uint64

	for _, batchSize := range []int{100, 1000, 5000} {
		b.Run(fmt.Sprintf("create_job_%d_tasks", batchSize), func(b *testing.B) {
			b.ReportAllocs()
			subs := make([]domain.JobSubmission, b.N)
			for i := 0; i < b.N; i++ {
				subs[i] = makeSub(fmt.Sprintf("bench-create-%d-%d", batchSize, benchSeq.Add(1)), batchSize)
			}
			samples := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			wallStart := time.Now()
			for i := 0; i < b.N; i++ {
				opStart := time.Now()
				if _, err := store.CreateJob(ctx, subs[i]); err != nil {
					b.Fatalf("CreateJob: %v", err)
				}
				samples = append(samples, time.Since(opStart))
			}
			totalElapsed := time.Since(wallStart)
			b.StopTimer()
			reportMetrics(b, samples, totalElapsed, batchSize)
		})
	}

	// Seed a dedicated 1,000-task job for read benchmarks.
	readSub := makeSub(fmt.Sprintf("bench-read-1000-%d", benchSeq.Add(1)), 1000)
	if _, err := store.CreateJob(ctx, readSub); err != nil {
		b.Fatalf("seed readSub: %v", err)
	}

	b.Run("get_job_progress_1000_tasks", func(b *testing.B) {
		b.ReportAllocs()
		samples := make([]time.Duration, 0, b.N)
		b.ResetTimer()
		wallStart := time.Now()
		for i := 0; i < b.N; i++ {
			opStart := time.Now()
			if _, err := store.GetJobProgress(ctx, readSub.ID); err != nil {
				b.Fatalf("GetJobProgress: %v", err)
			}
			samples = append(samples, time.Since(opStart))
		}
		totalElapsed := time.Since(wallStart)
		b.StopTimer()
		reportMetrics(b, samples, totalElapsed, 0)
	})

	b.Run("list_job_tasks_page200_of_1000", func(b *testing.B) {
		b.ReportAllocs()
		q := domain.TaskListQuery{JobID: readSub.ID, Limit: 200}
		samples := make([]time.Duration, 0, b.N)
		b.ResetTimer()
		wallStart := time.Now()
		for i := 0; i < b.N; i++ {
			opStart := time.Now()
			if _, err := store.ListJobTasks(ctx, q); err != nil {
				b.Fatalf("ListJobTasks: %v", err)
			}
			samples = append(samples, time.Since(opStart))
		}
		totalElapsed := time.Since(wallStart)
		b.StopTimer()
		reportMetrics(b, samples, totalElapsed, 0)
	})

	b.Run("create_job_100_tasks_concurrent_8", func(b *testing.B) {
		b.ReportAllocs()
		const workers = 8
		subs := make([]domain.JobSubmission, b.N)
		for i := 0; i < b.N; i++ {
			subs[i] = makeSub(fmt.Sprintf("bench-conc8-%d", benchSeq.Add(1)), 100)
		}
		samples := make([]time.Duration, b.N)
		var nextIdx atomic.Int64

		b.ResetTimer()
		wallStart := time.Now()
		var wg sync.WaitGroup
		errCh := make(chan error, workers)
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(nextIdx.Add(1) - 1)
					if idx >= b.N {
						return
					}
					opStart := time.Now()
					if _, err := store.CreateJob(ctx, subs[idx]); err != nil {
						errCh <- err
						return
					}
					samples[idx] = time.Since(opStart)
				}
			}()
		}
		wg.Wait()
		totalElapsed := time.Since(wallStart)
		b.StopTimer()
		close(errCh)
		for err := range errCh {
			b.Fatalf("concurrent CreateJob: %v", err)
		}
		reportMetrics(b, samples, totalElapsed, 100)
	})
}
