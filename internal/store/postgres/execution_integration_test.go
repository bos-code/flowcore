//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
	"github.com/jackc/pgx/v5"
)

var synth = []string{"synthetic"}

func noDelay(int) time.Duration { return 0 }

func newID(t *testing.T) domain.UUID {
	t.Helper()
	id, err := domain.NewUUIDv4()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func seedTasks(t *testing.T, s *postgres.Store, n int) domain.AcceptedJob {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	job, err := s.CreateJob(ctx, buildSyntheticSubmission(t, fmt.Sprintf("exec-%s-%d", t.Name(), time.Now().UnixNano()), n, 0))
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	return job
}

func claim(t *testing.T, s *postgres.Store, worker string, n int, lease time.Duration) []domain.ClaimedTask {
	t.Helper()
	got, err := s.ClaimTasks(context.Background(), postgres.ClaimParams{WorkerID: worker, TaskTypes: synth, MaxTasks: n, LeaseDuration: lease})
	if err != nil {
		t.Fatalf("ClaimTasks: %v", err)
	}
	return got
}

func taskStatus(t *testing.T, dsn string, id domain.UUID) string {
	t.Helper()
	n := queryCount(t, dsn, `SELECT CASE status WHEN 'queued' THEN 1 WHEN 'running' THEN 2 WHEN 'retry_wait' THEN 3 WHEN 'succeeded' THEN 4 WHEN 'failed' THEN 5 END FROM flowcore.tasks WHERE id = $1`, id.String())
	return [...]string{"", "queued", "running", "retry_wait", "succeeded", "failed"}[n]
}

func TestPhase04ClaimLeasesEachTaskOnce(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 3)

	first := claim(t, s, "w1", 2, 30*time.Second)
	if len(first) != 2 {
		t.Fatalf("first claim got %d tasks, want 2", len(first))
	}
	for _, c := range first {
		if c.Attempt != 1 || c.MaxAttempts != 3 || c.LeaseToken.IsZero() || c.TaskType != "synthetic" || !strings.Contains(string(c.Payload), `"seq"`) {
			t.Fatalf("unexpected claimed task %+v", c)
		}
		if st := taskStatus(t, dsn, c.TaskID); st != "running" {
			t.Fatalf("claimed task status %q, want running", st)
		}
	}
	second, err := s.ClaimTasks(context.Background(), postgres.ClaimParams{WorkerID: "w2", TaskTypes: []string{"other", "synthetic"}, MaxTasks: 5, LeaseDuration: time.Minute})
	if err != nil || len(second) != 1 {
		t.Fatalf("second claim got %d tasks, want 1", len(second))
	}
	if third := claim(t, s, "w3", 5, 30*time.Second); len(third) != 0 {
		t.Fatalf("third claim got %d tasks, want 0", len(third))
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'running'`); n != 3 {
		t.Fatalf("running attempts = %d, want 3", n)
	}
	if got, err := s.ClaimTasks(context.Background(), postgres.ClaimParams{WorkerID: "w", TaskTypes: []string{"other"}, MaxTasks: 5, LeaseDuration: time.Second}); err != nil || len(got) != 0 {
		t.Fatalf("claim of other type = %d, %v; want 0, nil", len(got), err)
	}
}

func TestPhase04ClaimRejectsBadParams(t *testing.T) {
	s, _, _ := setupMigratedStore(t, 0)
	bad := []postgres.ClaimParams{
		{WorkerID: "", TaskTypes: synth, MaxTasks: 1, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: nil, MaxTasks: 1, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: []string{"a", "a"}, MaxTasks: 1, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: []string{"a", " a "}, MaxTasks: 1, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: []string{"   "}, MaxTasks: 1, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: synth, MaxTasks: 0, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: synth, MaxTasks: 257, LeaseDuration: time.Second},
		{WorkerID: "w", TaskTypes: synth, MaxTasks: 1, LeaseDuration: 0},
	}
	for i, p := range bad {
		var ve *domain.ValidationError
		if _, err := s.ClaimTasks(context.Background(), p); !errors.As(err, &ve) {
			t.Fatalf("case %d: err = %v, want validation error", i, err)
		}
	}
}

func TestPhase04HeartbeatFencing(t *testing.T) {
	s, _, _ := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	c := claim(t, s, "w1", 1, 30*time.Second)[0]
	ctx := context.Background()

	exp, err := s.Heartbeat(ctx, c.TaskID, c.LeaseToken, time.Minute)
	if err != nil || !exp.After(c.LeaseExpiresAt) {
		t.Fatalf("Heartbeat = %v, %v; want later expiry than %v", exp, err, c.LeaseExpiresAt)
	}
	if _, err := s.Heartbeat(ctx, c.TaskID, newID(t), time.Minute); !errors.Is(err, postgres.ErrLeaseLost) {
		t.Fatalf("wrong token heartbeat err = %v, want lease_lost", err)
	}
	if _, err := s.Heartbeat(ctx, newID(t), c.LeaseToken, time.Minute); !errors.Is(err, postgres.ErrTaskNotFound) {
		t.Fatalf("unknown task heartbeat err = %v, want task_not_found", err)
	}
	atts, err := s.ListTaskAttempts(ctx, c.TaskID)
	if err != nil || len(atts) != 1 || atts[0].HeartbeatAt == nil || atts[0].LeaseExpiresAt == nil || !atts[0].LeaseExpiresAt.Equal(exp) {
		t.Fatalf("attempts after heartbeat = %+v, %v", atts, err)
	}
}

func TestPhase04CompleteReplayAndConflicts(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	c := claim(t, s, "w1", 1, 30*time.Second)[0]
	ctx := context.Background()

	out, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, []byte(`{"ok":true}`), noDelay)
	if err != nil || out.Status != domain.TaskStateSucceeded || out.Replayed || out.Attempt != 1 {
		t.Fatalf("CompleteTask = %+v, %v", out, err)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE id = $1 AND result = '{"ok":true}'::jsonb AND finished_at IS NOT NULL AND lease_token IS NULL`, c.TaskID.String()); n != 1 {
		t.Fatalf("succeeded row check = %d, want 1", n)
	}
	// Same outcome class replays with no writes, even with a different result body.
	out, err = s.CompleteTask(ctx, c.TaskID, c.LeaseToken, []byte(`{"ok":false}`), noDelay)
	if err != nil || !out.Replayed || out.Status != domain.TaskStateSucceeded {
		t.Fatalf("replayed CompleteTask = %+v, %v", out, err)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE id = $1 AND result = '{"ok":true}'::jsonb`, c.TaskID.String()); n != 1 {
		t.Fatal("replay changed the stored result")
	}
	// Different outcome class conflicts.
	_, err = s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, ErrorCode: "boom"})
	if !errors.Is(err, postgres.ErrAttemptAlreadyFinished) {
		t.Fatalf("fail after complete err = %v, want attempt_already_finished", err)
	}
	// A token from no attempt of this task is lease_lost; an unknown task is task_not_found.
	if _, err := s.CompleteTask(ctx, c.TaskID, newID(t), nil, noDelay); !errors.Is(err, postgres.ErrLeaseLost) {
		t.Fatalf("foreign token err = %v, want lease_lost", err)
	}
	if _, err := s.CompleteTask(ctx, newID(t), c.LeaseToken, nil, noDelay); !errors.Is(err, postgres.ErrTaskNotFound) {
		t.Fatalf("unknown task err = %v, want task_not_found", err)
	}
	// A duplicate ack replays even when its body would fail validation.
	big := []byte(`"` + strings.Repeat("x", 65536) + `"`)
	for _, body := range [][]byte{[]byte(`{bad`), big} {
		if out, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, body, noDelay); err != nil || !out.Replayed {
			t.Fatalf("duplicate ack with bad body = %+v, %v; want replay", out, err)
		}
	}
	if out, err := s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, ErrorCode: "Bad Code"}); !errors.Is(err, postgres.ErrAttemptAlreadyFinished) {
		t.Fatalf("fail with bad code after complete = %+v, %v; want attempt_already_finished", out, err)
	}
}

func TestPhase04CompleteValidatesBodyOnLiveLease(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	c := claim(t, s, "w1", 1, 30*time.Second)[0]
	ctx := context.Background()
	cases := []struct {
		body []byte
		code string
	}{
		{[]byte(`{bad`), "invalid_result"},
		{[]byte(`"` + strings.Repeat("x", 65536) + `"`), "result_too_large"},
		{[]byte(`"a\u0000b"`), "invalid_result"},
	}
	for _, tc := range cases {
		var ve *domain.ValidationError
		if _, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, tc.body, noDelay); !errors.As(err, &ve) || ve.Code != tc.code {
			t.Fatalf("CompleteTask(%.20q) err = %v, want %s", tc.body, err, tc.code)
		}
		if st := taskStatus(t, dsn, c.TaskID); st != "running" {
			t.Fatalf("status after rejected result = %q, want running (rolled back)", st)
		}
	}
	var ve *domain.ValidationError
	if _, err := s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, ErrorCode: "Bad Code"}); !errors.As(err, &ve) {
		t.Fatalf("FailTask bad code err = %v, want validation error", err)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'running'`); n != 1 {
		t.Fatalf("running attempts after rejected acks = %d, want 1", n)
	}
	if _, err := s.Complete(ctx, postgres.CompleteParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, Result: []byte(`"0123456789"`), MaxResultBytes: 8, Backoff: noDelay}); !errors.As(err, &ve) || ve.Code != "result_too_large" {
		t.Fatalf("Complete over caller limit err = %v, want result_too_large", err)
	}
	if _, err := s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, ErrorCode: "x", ErrorMessage: "0123456789", MaxErrorMessageBytes: 4}); !errors.As(err, &ve) {
		t.Fatalf("FailTask over caller message limit err = %v, want validation error", err)
	}
	if out, err := s.Complete(ctx, postgres.CompleteParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, Result: []byte(`{"ok":1}`), MaxResultBytes: 8, Backoff: noDelay}); err != nil || out.Status != domain.TaskStateSucceeded {
		t.Fatalf("Complete within caller limit = %+v, %v", out, err)
	}
	if out, err := s.Complete(ctx, postgres.CompleteParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, Result: []byte(`"0123456789"`), MaxResultBytes: 8, Backoff: noDelay}); err != nil || !out.Replayed {
		t.Fatalf("retried ack over caller limit = %+v, %v; want replay", out, err)
	}
}

func TestPhase04SubMillisecondLeaseRoundsUp(t *testing.T) {
	s, _, _ := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	c := claim(t, s, "w1", 1, 30*time.Second)[0]
	before := time.Now()
	exp, err := s.Heartbeat(context.Background(), c.TaskID, c.LeaseToken, time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	if !exp.After(before.Add(-time.Second)) {
		t.Fatalf("expiry %v not after heartbeat start", exp)
	}
}

func TestPhase04ReplayNeedsSameTask(t *testing.T) {
	s, _, _ := setupMigratedStore(t, 0)
	seedTasks(t, s, 2)
	cs := claim(t, s, "w1", 2, 30*time.Second)
	ctx := context.Background()
	if _, err := s.CompleteTask(ctx, cs[0].TaskID, cs[0].LeaseToken, nil, noDelay); err != nil {
		t.Fatal(err)
	}
	// Task 0's token presented against task 1 must not replay task 0's outcome.
	if _, err := s.CompleteTask(ctx, cs[1].TaskID, cs[0].LeaseToken, nil, noDelay); !errors.Is(err, postgres.ErrLeaseLost) {
		t.Fatalf("cross-task token err = %v, want lease_lost", err)
	}
}

func TestPhase04FailRetryThenPermanent(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	ctx := context.Background()
	c := claim(t, s, "w1", 1, 30*time.Second)[0]

	delay := func(n int) time.Duration { return time.Duration(n) * time.Hour }
	out, err := s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, Retryable: true, ErrorCode: "timeout", ErrorMessage: "upstream slow", Backoff: delay})
	if err != nil || out.Status != domain.TaskStateRetryWait || out.NextRunAt == nil || time.Until(*out.NextRunAt) < 59*time.Minute {
		t.Fatalf("retryable FailTask = %+v, %v", out, err)
	}
	if got := claim(t, s, "w2", 1, time.Second); len(got) != 0 {
		t.Fatal("task claimable before next_run_at")
	}
	// Replay of the same retryable ack returns the same next_run_at.
	replay, err := s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c.LeaseToken, Retryable: true, ErrorCode: "timeout", Backoff: delay})
	if err != nil || !replay.Replayed || replay.NextRunAt == nil || !replay.NextRunAt.Equal(*out.NextRunAt) {
		t.Fatalf("replayed FailTask = %+v, %v (first %v)", replay, err, out.NextRunAt)
	}

	execOnDB(t, dsn, `UPDATE flowcore.tasks SET next_run_at = clock_timestamp() WHERE id = $1`, c.TaskID.String())
	c2 := claim(t, s, "w2", 1, 30*time.Second)
	if len(c2) != 1 || c2[0].Attempt != 2 {
		t.Fatalf("re-claim = %+v, want attempt 2", c2)
	}
	// The first token is fenced off now.
	if _, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, nil, noDelay); !errors.Is(err, postgres.ErrAttemptAlreadyFinished) {
		t.Fatalf("old token complete err = %v, want attempt_already_finished", err)
	}
	if _, err := s.Heartbeat(ctx, c.TaskID, c.LeaseToken, time.Minute); !errors.Is(err, postgres.ErrLeaseLost) {
		t.Fatalf("old token heartbeat err = %v, want lease_lost", err)
	}
	out, err = s.FailTask(ctx, postgres.FailParams{TaskID: c.TaskID, LeaseToken: c2[0].LeaseToken, ErrorCode: "bad_input"})
	if err != nil || out.Status != domain.TaskStateFailed || out.NextRunAt != nil {
		t.Fatalf("permanent FailTask = %+v, %v", out, err)
	}
	atts, err := s.ListTaskAttempts(ctx, c.TaskID)
	if err != nil || len(atts) != 2 || atts[0].Outcome != domain.AttemptOutcomeRetryableFailure || atts[0].ErrorMessage != "upstream slow" ||
		atts[1].Outcome != domain.AttemptOutcomePermanentFailure || atts[1].ErrorCode != "bad_input" || atts[1].WorkerID != "w2" {
		t.Fatalf("attempts = %+v, %v", atts, err)
	}
}

func TestPhase04RetryableOnLastAttemptFails(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	ctx := context.Background()
	var last domain.AckOutcome
	for i := 1; i <= 3; i++ {
		execOnDB(t, dsn, `UPDATE flowcore.tasks SET next_run_at = clock_timestamp() WHERE status IN ('queued','retry_wait')`)
		c := claim(t, s, "w", 1, 30*time.Second)
		if len(c) != 1 || c[0].Attempt != i {
			t.Fatalf("attempt %d claim = %+v", i, c)
		}
		var err error
		last, err = s.FailTask(ctx, postgres.FailParams{TaskID: c[0].TaskID, LeaseToken: c[0].LeaseToken, Retryable: true, ErrorCode: "flaky", Backoff: noDelay})
		if err != nil {
			t.Fatal(err)
		}
	}
	if last.Status != domain.TaskStateFailed {
		t.Fatalf("after max attempts status = %s, want failed", last.Status)
	}
}

func TestPhase04SweepRecoversExpiredLeases(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 3)
	ctx := context.Background()
	cs := claim(t, s, "w1", 3, 50*time.Millisecond)
	if _, err := s.Heartbeat(ctx, cs[2].TaskID, cs[2].LeaseToken, time.Minute); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)

	n, err := s.SweepExpiredLeases(ctx, 1, noDelay)
	if err != nil || n != 1 {
		t.Fatalf("first sweep = %d, %v; want 1 (batch limit)", n, err)
	}
	n, err = s.SweepExpiredLeases(ctx, 10, noDelay)
	if err != nil || n != 1 {
		t.Fatalf("second sweep = %d, %v; want 1", n, err)
	}
	if n, _ := s.SweepExpiredLeases(ctx, 10, noDelay); n != 0 {
		t.Fatalf("third sweep = %d, want 0 (live lease untouched)", n)
	}
	for _, c := range cs[:2] {
		if st := taskStatus(t, dsn, c.TaskID); st != "retry_wait" {
			t.Fatalf("swept task status %q, want retry_wait", st)
		}
		if _, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, nil, noDelay); !errors.Is(err, postgres.ErrLeaseLost) {
			t.Fatalf("ack after sweep err = %v, want lease_lost", err)
		}
		atts, _ := s.ListTaskAttempts(ctx, c.TaskID)
		if len(atts) != 1 || atts[0].Outcome != domain.AttemptOutcomeLeaseExpired || atts[0].ErrorCode != "lease_expired" {
			t.Fatalf("swept attempts = %+v", atts)
		}
	}
	if st := taskStatus(t, dsn, cs[2].TaskID); st != "running" {
		t.Fatalf("heartbeated task status %q, want running", st)
	}
}

func TestPhase04SweepOnLastAttemptFails(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	execOnDB(t, dsn, `UPDATE flowcore.tasks SET max_attempts = 1`)
	c := claim(t, s, "w", 1, 20*time.Millisecond)[0]
	time.Sleep(100 * time.Millisecond)
	if n, err := s.SweepExpiredLeases(context.Background(), 10, noDelay); err != nil || n != 1 {
		t.Fatalf("sweep = %d, %v", n, err)
	}
	if st := taskStatus(t, dsn, c.TaskID); st != "failed" {
		t.Fatalf("status %q, want failed", st)
	}
}

func TestPhase04LateAckRecoversThenLeaseLost(t *testing.T) {
	s, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	ctx := context.Background()
	c := claim(t, s, "w1", 1, 30*time.Millisecond)[0]
	time.Sleep(120 * time.Millisecond)

	if _, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, []byte(`1`), noDelay); !errors.Is(err, postgres.ErrLeaseLost) {
		t.Fatalf("late ack err = %v, want lease_lost", err)
	}
	// The recovery committed even though the call returned an error.
	if st := taskStatus(t, dsn, c.TaskID); st != "retry_wait" {
		t.Fatalf("status after late ack %q, want retry_wait", st)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE task_id = $1 AND outcome = 'lease_expired'`, c.TaskID.String()); n != 1 {
		t.Fatalf("lease_expired attempts = %d, want 1", n)
	}
	if _, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, nil, noDelay); !errors.Is(err, postgres.ErrLeaseLost) {
		t.Fatalf("repeat late ack err = %v, want lease_lost", err)
	}
}

func TestPhase04ListAttemptsUnknownTask(t *testing.T) {
	s, _, _ := setupMigratedStore(t, 0)
	seedTasks(t, s, 1)
	if _, err := s.ListTaskAttempts(context.Background(), newID(t)); !errors.Is(err, postgres.ErrTaskNotFound) {
		t.Fatalf("err = %v, want task_not_found", err)
	}
}

// Concurrency (PHASE_04.md §12.3): 16 claimers over 1,000 tasks never lease a
// task twice, a sampler never sees two running attempts for one task, and
// every task ends succeeded exactly once.
func TestPhase04ConcurrentClaimersNoDoubleLease(t *testing.T) {
	const tasks, workers = 1000, 16
	s, _, dsn := setupMigratedStore(t, 20)
	seedTasks(t, s, tasks)

	sampleCtx, stopSampling := context.WithCancel(context.Background())
	samples := make(chan int64, 1)
	go func() {
		var worst, n int64
		for sampleCtx.Err() == nil {
			var dup int64
			if err := s.Pool().QueryRow(context.Background(), `SELECT count(*) FROM (SELECT task_id FROM flowcore.task_attempts WHERE outcome = 'running' GROUP BY task_id HAVING count(*) > 1) d`).Scan(&dup); err == nil {
				n++
				worst = max(worst, dup)
			}
		}
		if n == 0 {
			worst = -1
		}
		samples <- worst
	}()

	var mu sync.Mutex
	seen := map[domain.UUID]int{}
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ctx := context.Background()
			for {
				cs, err := s.ClaimTasks(ctx, postgres.ClaimParams{WorkerID: fmt.Sprintf("w%d", w), TaskTypes: synth, MaxTasks: 7, LeaseDuration: time.Minute})
				if err != nil {
					errs <- err
					return
				}
				if len(cs) == 0 {
					return
				}
				for _, c := range cs {
					mu.Lock()
					seen[c.TaskID]++
					mu.Unlock()
					if _, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, nil, noDelay); err != nil {
						errs <- err
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	stopSampling()
	if worst := <-samples; worst != 0 {
		t.Fatalf("sampler: worst duplicate-running count %d (-1 means no sample taken)", worst)
	}
	close(errs)
	for err := range errs {
		t.Fatalf("worker error: %v", err)
	}
	if len(seen) != tasks {
		t.Fatalf("claimed %d distinct tasks, want %d", len(seen), tasks)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("task %s claimed %d times", id, n)
		}
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'succeeded'`); n != tasks {
		t.Fatalf("succeeded = %d, want %d", n, tasks)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts`); n != tasks {
		t.Fatalf("attempts = %d, want %d", n, tasks)
	}
}

// Concurrency: sweepers racing acks on short leases. Each ack either wins
// (succeeded) or loses with lease_lost; the database never holds a task in a
// state that contradicts its attempts.
func TestPhase04SweepRacesAcks(t *testing.T) {
	const tasks = 200
	s, _, dsn := setupMigratedStore(t, 16)
	seedTasks(t, s, tasks)
	cs := claim(t, s, "w", tasks, 300*time.Millisecond)
	if len(cs) != tasks {
		t.Fatalf("claimed %d, want %d", len(cs), tasks)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				if _, err := s.SweepExpiredLeases(context.Background(), 17, noDelay); err != nil {
					t.Errorf("sweep: %v", err)
					return
				}
			}
		}()
	}
	// A heartbeater races the sweeper on the odd (late-acked) tasks. Each
	// heartbeat either renews by 1ms or finds the lease gone.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			for j := 1; j < tasks; j += 2 {
				_, err := s.Heartbeat(context.Background(), cs[j].TaskID, cs[j].LeaseToken, time.Millisecond)
				if err != nil && !errors.Is(err, postgres.ErrLeaseLost) {
					t.Errorf("heartbeat: %v", err)
					return
				}
			}
		}
	}()
	var won, lost int
	var mu sync.Mutex
	var ackWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		ackWG.Add(1)
		go func(i int) {
			defer ackWG.Done()
			// Even indexes ack inside the lease; odd ones after it has expired.
			for pass := 0; pass < 2; pass++ {
				if pass == 1 {
					time.Sleep(500 * time.Millisecond)
				}
				for j := i; j < tasks; j += 4 {
					if j%2 != pass {
						continue
					}
					_, err := s.CompleteTask(context.Background(), cs[j].TaskID, cs[j].LeaseToken, nil, noDelay)
					mu.Lock()
					switch {
					case err == nil:
						won++
					case errors.Is(err, postgres.ErrLeaseLost):
						lost++
					default:
						t.Errorf("ack: %v", err)
					}
					mu.Unlock()
				}
			}
		}(i)
	}
	ackWG.Wait()
	cancel()
	wg.Wait()

	if won == 0 || lost == 0 {
		t.Fatalf("race not exercised: won %d, lost %d", won, lost)
	}
	if won+lost != tasks {
		t.Fatalf("won %d + lost %d != %d", won, lost, tasks)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'succeeded'`); int(n) != won {
		t.Fatalf("succeeded = %d, acks won = %d", n, won)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'retry_wait'`); int(n) != lost {
		t.Fatalf("retry_wait = %d, acks lost = %d", n, lost)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'lease_expired'`); int(n) != lost {
		t.Fatalf("lease_expired attempts = %d, acks lost = %d", n, lost)
	}
	t.Logf("acks won %d, lost %d", won, lost)
}

// §12.2: a database outage in the middle of a claim transaction leaves no
// orphan attempt and no half-claimed task. A trigger holds the claim's final
// UPDATE open while the TCP proxy drops the connection.
func TestPhase04ClaimOutageLeavesNoOrphanAttempt(t *testing.T) {
	seeder, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, seeder, 4)
	execOnDB(t, dsn, `CREATE FUNCTION flowcore.test_slow_claim() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$`)
	execOnDB(t, dsn, `CREATE TRIGGER test_slow_claim BEFORE UPDATE ON flowcore.tasks FOR EACH ROW
WHEN (NEW.status = 'running') EXECUTE FUNCTION flowcore.test_slow_claim()`)

	proxy := newTCPFaultProxy(t, targetAddrFromDSN(t, dsn))
	cfg := newTestConfig(withHostPortInURL(t, dsn, proxy.Addr()))
	cfg.MaxConns = 2
	cfg.ConnectTimeout = time.Second
	cfg.QueryTimeout = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer s.Close()

	done := make(chan error, 1)
	go func() {
		_, err := s.ClaimTasks(ctx, postgres.ClaimParams{WorkerID: "w", TaskTypes: synth, MaxTasks: 4, LeaseDuration: time.Minute})
		done <- err
	}()
	// Wait until the claim's UPDATE is inside the trigger, then cut the link.
	deadline := time.Now().Add(5 * time.Second)
	for queryCount(t, dsn, `SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%WITH picked AS%' AND wait_event = 'PgSleep'`) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("claim never reached the trigger")
		}
		time.Sleep(20 * time.Millisecond)
	}
	proxy.Break()
	if err := <-done; err == nil {
		t.Fatal("claim succeeded across a dropped connection")
	}
	// The server-side backend finishes its sleep, then finds the client gone and
	// aborts. Wait for it before checking.
	deadline = time.Now().Add(10 * time.Second)
	for queryCount(t, dsn, `SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%WITH picked AS%' AND pid <> pg_backend_pid()`) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("claim backend still running")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts`); n != 0 {
		t.Fatalf("orphan attempts after outage = %d, want 0", n)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'queued' AND attempt_count = 0 AND lease_token IS NULL`); n != 4 {
		t.Fatalf("queued untouched tasks = %d, want 4", n)
	}
}

// §12.2: the runtime grants that VerifySchema checks (USAGE; SELECT on the
// ledger; SELECT, INSERT, UPDATE on jobs, tasks, task_attempts; no DELETE, no
// DDL) are enough for every Phase 04 store statement.
func TestPhase04LeastPrivilegeRoleRunsExecution(t *testing.T) {
	adminURL := requireIntegrationEnv(t)
	dbName, dsn := createTempDB(t, adminURL)
	migrateTempDB(t, dsn)
	roleName := fmt.Sprintf("flowcore_runtime_%d_%d", time.Now().UnixNano(), itSeq.Add(1))
	const rolePass = "runtime_secret_pw_p04"
	role := pgx.Identifier{roleName}.Sanitize()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	admin, err := connectAdmin(ctx, adminURL)
	if err != nil {
		t.Fatalf("connectAdmin: %v", err)
	}
	defer admin.Close(context.Background())
	if _, err := admin.Exec(ctx, fmt.Sprintf("CREATE ROLE %s NOSUPERUSER NOCREATEDB NOCREATEROLE LOGIN PASSWORD '%s'", role, rolePass)); err != nil {
		t.Fatalf("CREATE ROLE: %v", err)
	}
	if _, err := admin.Exec(ctx, fmt.Sprintf("GRANT CONNECT ON DATABASE %s TO %s", pgx.Identifier{dbName}.Sanitize(), role)); err != nil {
		t.Fatalf("GRANT CONNECT: %v", err)
	}
	t.Cleanup(func() {
		c2, cancel2 := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel2()
		if c, err := connectAdmin(c2, dsn); err == nil {
			_, _ = c.Exec(c2, fmt.Sprintf("DROP OWNED BY %s", role))
			_ = c.Close(context.Background())
		}
		if ac, err := connectAdmin(c2, adminURL); err == nil {
			_, _ = ac.Exec(c2, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = $1`, roleName)
			_, _ = ac.Exec(c2, fmt.Sprintf("DROP OWNED BY %s", role))
			_, _ = ac.Exec(c2, fmt.Sprintf("DROP ROLE IF EXISTS %s", role))
			_ = ac.Close(context.Background())
		}
	})
	execOnDB(t, dsn, fmt.Sprintf(`REVOKE ALL ON SCHEMA flowcore FROM PUBLIC; REVOKE ALL ON ALL TABLES IN SCHEMA flowcore FROM PUBLIC;
GRANT USAGE ON SCHEMA flowcore TO %[1]s;
GRANT SELECT ON flowcore.schema_migrations TO %[1]s;
GRANT SELECT, INSERT, UPDATE ON flowcore.jobs, flowcore.tasks, flowcore.task_attempts TO %[1]s;`, role))

	s, err := postgres.New(ctx, newTestConfig(withUserInURL(t, dsn, roleName, rolePass)))
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer s.Close()
	if err := s.VerifySchema(ctx); err != nil {
		t.Fatalf("VerifySchema with runtime grants: %v", err)
	}
	seedTasks(t, s, 3)
	// The lease must outlast the claim plus two heartbeat round trips on a
	// slow runner; a 50ms lease let cs[1] expire before its heartbeat.
	cs, err := s.ClaimTasks(ctx, postgres.ClaimParams{WorkerID: "w", TaskTypes: synth, MaxTasks: 3, LeaseDuration: time.Second})
	if err != nil || len(cs) != 3 {
		t.Fatalf("ClaimTasks = %d, %v", len(cs), err)
	}
	if _, err := s.Heartbeat(ctx, cs[0].TaskID, cs[0].LeaseToken, time.Minute); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if _, err := s.Heartbeat(ctx, cs[1].TaskID, cs[1].LeaseToken, time.Minute); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if _, err := s.CompleteTask(ctx, cs[0].TaskID, cs[0].LeaseToken, []byte(`{"ok":1}`), noDelay); err != nil {
		t.Fatalf("CompleteTask: %v", err)
	}
	if _, err := s.FailTask(ctx, postgres.FailParams{TaskID: cs[1].TaskID, LeaseToken: cs[1].LeaseToken, Retryable: true, ErrorCode: "x", ErrorMessage: "y", Backoff: noDelay}); err != nil {
		t.Fatalf("FailTask: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	if n, err := s.SweepExpiredLeases(ctx, 10, noDelay); err != nil || n != 1 {
		t.Fatalf("SweepExpiredLeases = %d, %v", n, err)
	}
	if _, err := s.ListTaskAttempts(ctx, cs[1].TaskID); err != nil {
		t.Fatalf("ListTaskAttempts: %v", err)
	}
}

// F5 (ack side): the connection drops while the complete transaction is
// inside its task UPDATE. The attempt row was already marked succeeded in the
// same transaction, so both must roll back together: the task stays running
// under the same lease with its attempt still running, and a retried ack on a
// healthy connection then succeeds once.
func TestPhase04AckOutageLeavesNoPartialTransition(t *testing.T) {
	seeder, _, dsn := setupMigratedStore(t, 0)
	seedTasks(t, seeder, 1)
	c := claim(t, seeder, "w", 1, time.Minute)[0]
	execOnDB(t, dsn, `CREATE FUNCTION flowcore.test_slow_ack() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$`)
	execOnDB(t, dsn, `CREATE TRIGGER test_slow_ack BEFORE UPDATE ON flowcore.tasks FOR EACH ROW
WHEN (NEW.status = 'succeeded') EXECUTE FUNCTION flowcore.test_slow_ack()`)

	proxy := newTCPFaultProxy(t, targetAddrFromDSN(t, dsn))
	cfg := newTestConfig(withHostPortInURL(t, dsn, proxy.Addr()))
	cfg.MaxConns = 2
	cfg.ConnectTimeout = time.Second
	cfg.QueryTimeout = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := postgres.New(ctx, cfg)
	if err != nil {
		t.Fatalf("postgres.New: %v", err)
	}
	defer s.Close()

	done := make(chan error, 1)
	go func() {
		_, err := s.CompleteTask(ctx, c.TaskID, c.LeaseToken, []byte(`{"ok":true}`), noDelay)
		done <- err
	}()
	deadline := time.Now().Add(5 * time.Second)
	for queryCount(t, dsn, `SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND pid <> pg_backend_pid()`) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("ack never reached the trigger")
		}
		time.Sleep(20 * time.Millisecond)
	}
	proxy.Break()
	if err := <-done; err == nil {
		t.Fatal("ack succeeded across a dropped connection")
	}
	deadline = time.Now().Add(10 * time.Second)
	for queryCount(t, dsn, `SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'PgSleep' AND pid <> pg_backend_pid()`) > 0 {
		if time.Now().After(deadline) {
			t.Fatal("ack backend still running")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.tasks WHERE status = 'running' AND attempt_count = 1 AND result IS NULL`); n != 1 {
		t.Fatalf("running tasks after ack outage = %d, want 1", n)
	}
	if n := queryCount(t, dsn, `SELECT count(*) FROM flowcore.task_attempts WHERE outcome = 'running' AND finished_at IS NULL`); n != 1 {
		t.Fatalf("running attempts after ack outage = %d, want 1", n)
	}

	execOnDB(t, dsn, `DROP TRIGGER test_slow_ack ON flowcore.tasks`)
	out, err := seeder.CompleteTask(context.Background(), c.TaskID, c.LeaseToken, []byte(`{"ok":true}`), noDelay)
	if err != nil || out.Status != domain.TaskStateSucceeded || out.Replayed || out.Attempt != 1 {
		t.Fatalf("retried ack = %+v, %v", out, err)
	}
}
