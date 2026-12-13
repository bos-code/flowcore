//go:build integration

package migrations

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestPostgresFoundation(t *testing.T) {
	if os.Getenv("FLOWCORE_INTEGRATION_TEST") != "1" || os.Getenv("PGDATABASE") != "flowcore_test" {
		t.Fatal("requires a fresh disposable flowcore_test database and FLOWCORE_INTEGRATION_TEST=1")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	query := func(sql string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", "-X", "-w", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-v", "VERBOSITY=verbose", "-f", "-")
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}
	must := func(sql string) string {
		t.Helper()
		out, err := query(sql)
		if err != nil {
			t.Fatalf("query failed: %v\n%s", err, out)
		}
		return out
	}
	assert := func(sql, want string) {
		t.Helper()
		if got := must(sql); got != want {
			t.Fatalf("want %q, got %q for %s", want, got, sql)
		}
	}
	reject := func(sql, state string) {
		t.Helper()
		out, err := query(sql)
		if err == nil || !strings.Contains(out, "ERROR:  "+state+":") {
			t.Fatalf("expected SQLSTATE %s, got %v\n%s", state, err, out)
		}
	}
	all, err := load(source)
	if err != nil {
		t.Fatal(err)
	}
	run := func(ms []migration) (string, error) {
		var out bytes.Buffer
		err := apply(ctx, ms, &out, &out)
		return out.String(), err
	}
	assert("SELECT (to_regnamespace('flowcore') IS NULL)::text;", "true")
	holder := exec.CommandContext(ctx, "psql", "-X", "-w", "-q", "-v", "ON_ERROR_STOP=1")
	in, err := holder.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	holder.Stdout, holder.Stderr = io.Discard, os.Stderr
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = in.Close(); _ = holder.Process.Kill(); _ = holder.Wait() }()
	if _, err := io.WriteString(in, "BEGIN; SELECT pg_advisory_xact_lock(1179406167,1);\n"); err != nil {
		t.Fatal(err)
	}
	wait := func(granted bool, count string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			sql := fmt.Sprintf("SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND classid=1179406167 AND objid=1 AND objsubid=2 AND granted=%t;", granted)
			if must(sql) == count {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("migration lock observation timed out: granted=%t count=%s", granted, count)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	wait(true, "1")
	type result struct {
		out string
		err error
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() { out, err := run(all); results <- result{out, err} }()
	}
	wait(false, "2")
	if _, err := io.WriteString(in, "COMMIT;\n\\q\n"); err != nil {
		t.Fatal(err)
	}
	_ = in.Close()
	if err := holder.Wait(); err != nil {
		t.Fatal(err)
	}
	count := 0
	for i := 0; i < 2; i++ {
		r := <-results
		if r.err != nil {
			t.Fatalf("concurrent migration failed: %v\n%s", r.err, r.out)
		}
		count += strings.Count(r.out, "Applying 0001_execution.sql")
	}
	if count != 1 {
		t.Fatalf("migration applied %d times", count)
	}
	assert("SELECT count(*) FROM flowcore.schema_migrations;", "2")
	assert("SELECT count(*) FROM information_schema.tables WHERE table_schema='flowcore' AND table_type='BASE TABLE';", "4")
	assert("SELECT count(*) FROM pg_indexes WHERE schemaname='flowcore' AND indexname IN ('tasks_job_status_idx','tasks_claim_idx','tasks_expired_lease_idx','task_attempts_one_running_idx');", "4")
	t.Log("PASS fresh migration, indexes and concurrent migration serialization")
	const job = "'10000000-0000-4000-8000-000000000001'"
	const task = "'20000000-0000-4000-8000-000000000001'"
	const token = "'30000000-0000-4000-8000-000000000001'"
	const missing = "'ffffffff-ffff-ffff-ffff-ffffffffffff'"
	const hash = "decode(repeat('ab',32),'hex')"
	must("INSERT INTO flowcore.jobs(id,idempotency_key,request_hash) VALUES (" + job + ",'integration-seed'," + hash + ");")
	must("INSERT INTO flowcore.tasks(id,job_id,task_type) VALUES (" + task + "," + job + ",'synthetic');")
	must("BEGIN; INSERT INTO flowcore.task_attempts(task_id,attempt_number,token,worker_id) VALUES (" + task + ",1," + token + ",'worker-a'); UPDATE flowcore.tasks SET status='running', attempt_count=1,next_run_at=NULL,lease_token=" + token + ",lease_expires_at=clock_timestamp()+interval '30 seconds' WHERE id=" + task + "; COMMIT;")
	assert("SELECT count(*) FROM flowcore.task_attempts WHERE outcome='running';", "1")
	t.Log("PASS valid job/task/attempt insertion")
	reject("INSERT INTO flowcore.jobs(id,idempotency_key,request_hash) VALUES ("+job+",'other',"+hash+");", "23505")
	reject("INSERT INTO flowcore.jobs(idempotency_key,request_hash) VALUES ('integration-seed',"+hash+");", "23505")
	reject("INSERT INTO flowcore.tasks(job_id,task_type) VALUES ("+missing+",'synthetic');", "23503")
	reject("INSERT INTO flowcore.tasks(job_id,task_type,status) VALUES ("+job+",'synthetic','invalid');", "23514")
	reject("INSERT INTO flowcore.tasks(job_id,task_type,attempt_count) VALUES ("+job+",'synthetic',4);", "23514")
	reject("INSERT INTO flowcore.tasks(job_id,task_type,max_attempts) VALUES ("+job+",'synthetic',0);", "23514")
	reject("INSERT INTO flowcore.tasks(job_id,task_type,attempt_count,max_attempts) VALUES ("+job+",'synthetic',3,3);", "23514")
	reject("INSERT INTO flowcore.tasks(job_id,task_type,payload) VALUES ("+job+",'synthetic',to_jsonb(repeat('x',65537)));", "23514")
	reject("INSERT INTO flowcore.tasks(job_id,task_type,status,attempt_count,next_run_at) VALUES ("+job+",'synthetic','running',1,NULL);", "23514")
	reject("UPDATE flowcore.tasks SET lease_token="+missing+" WHERE id="+task+";", "23503")
	reject("UPDATE flowcore.tasks SET lease_expires_at='infinity' WHERE id="+task+";", "23514")
	reject("INSERT INTO flowcore.task_attempts(task_id,attempt_number,worker_id) VALUES ("+task+",2,'worker-b');", "23505")
	reject("INSERT INTO flowcore.task_attempts(task_id,attempt_number,worker_id) VALUES ("+task+",0,'worker-b');", "23514")
	reject("INSERT INTO flowcore.task_attempts(task_id,attempt_number,worker_id) VALUES ("+missing+",1,'worker-b');", "23503")
	reject("UPDATE flowcore.task_attempts SET outcome='succeeded' WHERE task_id="+task+";", "23514")
	t.Log("PASS uniqueness, foreign keys, state, attempts, payload and lease constraints")
	must("BEGIN; INSERT INTO flowcore.jobs(idempotency_key,request_hash) VALUES ('rollback-seed'," + hash + "); ROLLBACK;")
	assert("SELECT count(*) FROM flowcore.jobs WHERE idempotency_key='rollback-seed';", "0")
	failed := append(append([]migration(nil), all...), migration{3, "0003_failure.sql", "CREATE TABLE flowcore.rollback_probe(id integer); SELECT 1/0;"})
	if out, err := run(failed); err == nil || !strings.Contains(out, "division by zero") {
		t.Fatalf("expected deliberate migration error: %v\n%s", err, out)
	}
	assert("SELECT (to_regclass('flowcore.rollback_probe') IS NULL)::text;", "true")
	assert("SELECT count(*) FROM flowcore.schema_migrations;", "2")
	changed := append([]migration(nil), all...)
	changed[0].sql += "\n-- changed"
	if out, err := run(changed); err == nil || !strings.Contains(out, "modified") {
		t.Fatalf("checksum drift not rejected: %v\n%s", err, out)
	}
	t.Log("PASS transaction rollback, failed migration rollback and checksum validation")
	if out, err := run(all); err != nil || strings.Contains(out, "Applying ") {
		t.Fatalf("repeat migration failed: %v\n%s", err, out)
	}
	assert("SELECT count(*) FROM flowcore.jobs;", "1")
	assert("SELECT count(*) FROM flowcore.tasks;", "1")
	assert("SELECT count(*) FROM flowcore.task_attempts;", "1")
	t.Log("PASS repeated migration and record preservation")

	// Phase 04 (0002): result, error and heartbeat constraints.
	reject("UPDATE flowcore.task_attempts SET error_code='boom' WHERE task_id="+task+";", "23514")
	reject("UPDATE flowcore.task_attempts SET error_message='boom' WHERE task_id="+task+";", "23514")
	reject("UPDATE flowcore.task_attempts SET heartbeat_at='infinity' WHERE task_id="+task+";", "23514")
	reject("UPDATE flowcore.tasks SET result='{}'::jsonb WHERE id="+task+";", "23514")
	reject("BEGIN; UPDATE flowcore.task_attempts SET outcome='retryable_failure', finished_at=clock_timestamp(), error_message='no code' WHERE task_id="+task+"; ROLLBACK;", "23514")
	reject("BEGIN; UPDATE flowcore.task_attempts SET outcome='retryable_failure', finished_at=clock_timestamp(), error_code=repeat('x',65) WHERE task_id="+task+"; ROLLBACK;", "23514")
	reject("BEGIN; UPDATE flowcore.task_attempts SET outcome='retryable_failure', finished_at=clock_timestamp(), error_code='x', error_message=repeat('m',1025) WHERE task_id="+task+"; ROLLBACK;", "23514")
	must("BEGIN; UPDATE flowcore.task_attempts SET heartbeat_at=clock_timestamp(), lease_expires_at=clock_timestamp()+interval '30 seconds' WHERE task_id=" + task + "; UPDATE flowcore.task_attempts SET outcome='retryable_failure', finished_at=clock_timestamp(), error_code='upstream_timeout', error_message='timed out' WHERE task_id=" + task + "; ROLLBACK;")
	must("BEGIN; UPDATE flowcore.task_attempts SET outcome='succeeded', finished_at=clock_timestamp() WHERE task_id=" + task + "; UPDATE flowcore.tasks SET status='succeeded', lease_token=NULL, lease_expires_at=NULL, finished_at=clock_timestamp(), result='{\"ok\":true}'::jsonb WHERE id=" + task + "; ROLLBACK;")
	assert("SELECT count(*) FROM pg_constraint WHERE conrelid IN ('flowcore.tasks'::regclass, 'flowcore.task_attempts'::regclass) AND conname IN ('task_attempts_heartbeat_at_finite','task_attempts_lease_expires_at_finite','task_attempts_error_code_length','task_attempts_error_message_length','task_attempts_error_only_on_failure','task_attempts_message_needs_code','tasks_result_length','tasks_result_only_on_success');", "8")
	reject("BEGIN; UPDATE flowcore.task_attempts SET heartbeat_at='infinity' WHERE task_id="+task+"; ROLLBACK;", "23514")
	reject("BEGIN; UPDATE flowcore.tasks SET result=to_jsonb(repeat('r',65537)) WHERE id="+task+"; ROLLBACK;", "23514")
	t.Log("PASS 0002 result, error and heartbeat constraints")

	// Upgrade path: a database migrated only to 0001 that already holds rows
	// gains 0002 in place, keeps its rows, and leaves the new columns NULL.
	must(`BEGIN;
ALTER TABLE flowcore.task_attempts DROP COLUMN heartbeat_at, DROP COLUMN lease_expires_at, DROP COLUMN error_code, DROP COLUMN error_message;
ALTER TABLE flowcore.tasks DROP COLUMN result;
DELETE FROM flowcore.schema_migrations WHERE version = 2;
COMMIT;`)
	assert("SELECT count(*) FROM flowcore.schema_migrations;", "1")
	if out, err := run(all); err != nil || strings.Count(out, "Applying ") != 1 || !strings.Contains(out, "Applying 0002_execution_results.sql") {
		t.Fatalf("upgrade from 0001 failed: %v\n%s", err, out)
	}
	assert("SELECT count(*) FROM flowcore.schema_migrations;", "2")
	assert("SELECT count(*) FROM flowcore.task_attempts WHERE heartbeat_at IS NULL AND lease_expires_at IS NULL AND error_code IS NULL AND error_message IS NULL;", "1")
	assert("SELECT count(*) FROM flowcore.tasks WHERE result IS NULL;", "1")
	t.Log("PASS upgrade from a 0001-only database with existing rows")
	t.Run("invalid_connection", func(t *testing.T) {
		t.Setenv("PGDATABASE", "flowcore_missing_database")
		if out, err := run(all); err == nil || !strings.Contains(out, "does not exist") {
			t.Fatalf("expected missing database error: %v\n%s", err, out)
		}
	})
}
