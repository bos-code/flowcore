#!/usr/bin/env bash
set -euo pipefail

# Reproducible Phase 03 local operator demo (22 steps):
# Exercises durable 1,000-task job submission, cursor pagination, idempotency
# replay (identical & reordered keys), 409 conflict rejection, 10-way concurrent
# duplicate submission, flowcore restart recovery, PostgreSQL outage/recovery,
# and clean SIGINT shutdown with zero leaked pg_stat_activity sessions.

for cmd in go docker curl awk grep sed sort wc mktemp tr; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    printf 'ERROR: required tool %q not found on PATH\n' "$cmd" >&2
    exit 1
  fi
done

if ! docker compose version >/dev/null 2>&1; then
  printf 'ERROR: docker compose plugin is required\n' >&2
  exit 1
fi

export COMPOSE_PROJECT_NAME="${FLOWCORE_DEMO_PROJECT:-flowcore-p3-demo-$$}"
export FLOWCORE_DB_PORT="${FLOWCORE_DB_PORT:-55433}"
export FLOWCORE_LISTEN_ADDR="${FLOWCORE_LISTEN_ADDR:-127.0.0.1:18080}"

if [ -z "${FLOWCORE_DB_PASSWORD:-}" ]; then
  if command -v openssl >/dev/null 2>&1; then
    FLOWCORE_DB_PASSWORD="$(openssl rand -hex 16)"
  else
    FLOWCORE_DB_PASSWORD="$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n\r')"
  fi
fi
export FLOWCORE_DB_PASSWORD

export PGHOST=127.0.0.1
export PGPORT="$FLOWCORE_DB_PORT"
export PGUSER=flowcore
export PGDATABASE=flowcore
export PGPASSWORD="$FLOWCORE_DB_PASSWORD"
export PGCONNECT_TIMEOUT=5

export FLOWCORE_DATABASE_URL="postgres://flowcore:${FLOWCORE_DB_PASSWORD}@127.0.0.1:${FLOWCORE_DB_PORT}/flowcore?sslmode=disable"
export FLOWCORE_DB_MAX_CONNS="${FLOWCORE_DB_MAX_CONNS:-10}"
export FLOWCORE_DB_MIN_CONNS="${FLOWCORE_DB_MIN_CONNS:-0}"
export FLOWCORE_DB_CONNECT_TIMEOUT="${FLOWCORE_DB_CONNECT_TIMEOUT:-2s}"
export FLOWCORE_DB_QUERY_TIMEOUT="${FLOWCORE_DB_QUERY_TIMEOUT:-5s}"
export FLOWCORE_DB_HEALTH_TIMEOUT="${FLOWCORE_DB_HEALTH_TIMEOUT:-2s}"
export FLOWCORE_DB_MAX_CONN_LIFETIME="${FLOWCORE_DB_MAX_CONN_LIFETIME:-30m}"
export FLOWCORE_DB_MAX_CONN_IDLE_TIME="${FLOWCORE_DB_MAX_CONN_IDLE_TIME:-5m}"
export FLOWCORE_DB_HEALTH_CHECK_PERIOD="${FLOWCORE_DB_HEALTH_CHECK_PERIOD:-5s}"

export FLOWCORE_MAX_REQUEST_BODY_BYTES="${FLOWCORE_MAX_REQUEST_BODY_BYTES:-16777216}"
export FLOWCORE_MAX_TASKS_PER_JOB="${FLOWCORE_MAX_TASKS_PER_JOB:-5000}"
export FLOWCORE_MAX_TASK_PAYLOAD_BYTES="${FLOWCORE_MAX_TASK_PAYLOAD_BYTES:-65536}"
export FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES="${FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES:-256}"
export FLOWCORE_MAX_TASK_TYPE_BYTES="${FLOWCORE_MAX_TASK_TYPE_BYTES:-128}"
export FLOWCORE_DEFAULT_PAGE_LIMIT="${FLOWCORE_DEFAULT_PAGE_LIMIT:-100}"
export FLOWCORE_MAX_PAGE_LIMIT="${FLOWCORE_MAX_PAGE_LIMIT:-200}"
export LC_ALL=C

WORK_DIR="$(mktemp -d)"
SERVER_PID=""
ACTIVE_LOG="$WORK_DIR/flowcore_run1.log"
CLEANED_UP=0
UUID_RE='[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}'

fail() {
  printf 'ERROR: %s\n' "$1" >&2
  if [ -f "$ACTIVE_LOG" ]; then
    printf '--- recent flowcore log (%s) ---\n' "$ACTIVE_LOG" >&2
    cat "$ACTIVE_LOG" >&2 || true
  fi
  exit 1
}

cleanup() {
  local exit_code=$?
  if [ "$CLEANED_UP" -eq 1 ]; then
    exit "$exit_code"
  fi
  CLEANED_UP=1
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -INT "$SERVER_PID" 2>/dev/null || true
    for _ in $(seq 1 20); do
      if ! kill -0 "$SERVER_PID" 2>/dev/null; then
        break
      fi
      sleep 0.25
    done
    if kill -0 "$SERVER_PID" 2>/dev/null; then
      kill -KILL "$SERVER_PID" 2>/dev/null || true
    fi
    wait "$SERVER_PID" 2>/dev/null || true
  fi
  docker compose down -v >/dev/null 2>&1 || true
  rm -rf "$WORK_DIR"
  exit "$exit_code"
}
trap cleanup EXIT INT TERM

wait_for_pg_isready() {
  local attempts=45
  local i
  for i in $(seq 1 "$attempts"); do
    if docker compose exec -T postgres pg_isready -h 127.0.0.1 -U flowcore -d flowcore >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  fail "PostgreSQL did not become ready via pg_isready"
}

psql_scalar() {
  local sql="$1"
  docker compose exec -T postgres psql -X -At -v ON_ERROR_STOP=1 -U flowcore -d flowcore -c "$sql" | tr -d '\r'
}

http_get() {
  local url="$1"
  local out_file="$2"
  local code
  code="$(curl -sS -o "$out_file" -w '%{http_code}' "$url" 2>/dev/null)" || true
  if [ -z "$code" ]; then
    code="000"
  fi
  printf '%s' "$code"
}

http_post_json() {
  local url="$1"
  local payload_file="$2"
  local out_file="$3"
  local code
  code="$(curl -sS -X POST -H 'Content-Type: application/json' --data-binary "@${payload_file}" -o "$out_file" -w '%{http_code}' "$url" 2>/dev/null)" || true
  if [ -z "$code" ]; then
    code="000"
  fi
  printf '%s' "$code"
}

wait_for_health() {
  local path="$1"
  local expected_code="$2"
  local expected_status="$3"
  local expected_reason="$4"
  local timeout_secs="$5"
  local url="http://${FLOWCORE_LISTEN_ADDR}${path}"
  local body_file="$WORK_DIR/health_body.json"
  local deadline=$((SECONDS + timeout_secs))
  local last_code="000"
  local last_body=""

  while [ "$SECONDS" -lt "$deadline" ]; do
    if [ -n "$SERVER_PID" ] && ! kill -0 "$SERVER_PID" 2>/dev/null; then
      fail "flowcore exited unexpectedly while polling ${path}"
    fi
    last_code="$(http_get "$url" "$body_file")"
    last_body="$(cat "$body_file" 2>/dev/null || true)"
    if [ "$last_code" = "$expected_code" ] && printf '%s' "$last_body" | grep -Eq "\"status\"[[:space:]]*:[[:space:]]*\"${expected_status}\""; then
      if [ -z "$expected_reason" ] || printf '%s' "$last_body" | grep -Eq "\"reason\"[[:space:]]*:[[:space:]]*\"${expected_reason}\""; then
        printf '  %s -> HTTP %s %s\n' "$path" "$last_code" "$last_body"
        return 0
      fi
    fi
    sleep 0.5
  done

  fail "timed out waiting for ${path} == HTTP ${expected_code} (${expected_status}/${expected_reason}); last was HTTP ${last_code} ${last_body}"
}

json_get_str() {
  local file="$1"
  local key="$2"
  grep -oE "\"${key}\"[[:space:]]*:[[:space:]]*\"[^\"]*\"" "$file" \
    | awk 'NR==1{ sub(/^[^:]+:[[:space:]]*"/, ""); sub(/"$/, ""); print; exit }' || true
}

json_get_scalar() {
  local file="$1"
  local key="$2"
  grep -oE "\"${key}\"[[:space:]]*:[[:space:]]*(-?[0-9]+(\.[0-9]+)?|true|false)" "$file" \
    | awk 'NR==1{ sub(/^[^:]+:[[:space:]]*/, ""); print; exit }' || true
}

assert_eq() {
  local actual="$1"
  local expected="$2"
  local label="$3"
  if [ "$actual" != "$expected" ]; then
    fail "${label}: expected '${expected}', got '${actual}'"
  fi
}

assert_zero_number() {
  local actual="$1"
  local label="$2"
  if ! awk -v v="$actual" 'BEGIN { exit !(v ~ /^-?[0-9]+(\.[0-9]+)?$/ && (v + 0) == 0) }'; then
    fail "${label}: expected numeric 0, got '${actual}'"
  fi
}

assert_uuid() {
  local val="$1"
  local label="$2"
  if ! printf '%s' "$val" | grep -Eq "^${UUID_RE}$"; then
    fail "${label}: expected UUID, got '${val}'"
  fi
}

build_tasks_payload() {
  local out_file="$1"
  local idem_key="$2"
  local count="$3"
  local reordered="$4"
  local seq_offset="$5"

  awk -v key="$idem_key" -v count="$count" -v reordered="$reordered" -v offset="$seq_offset" '
    BEGIN {
      if (reordered == 1) {
        printf "{\"tasks\":["
      } else {
        printf "{\"idempotency_key\":\"%s\",\"tasks\":[", key
      }
      for (i = 0; i < count; i++) {
        if (i > 0) printf ","
        seq = i + offset
        if (reordered == 1) {
          printf "{\"max_attempts\":3,\"payload\":{\"seq\":%d},\"type\":\"synthetic\"}", seq
        } else {
          printf "{\"type\":\"synthetic\",\"payload\":{\"seq\":%d},\"max_attempts\":3}", seq
        }
      }
      if (reordered == 1) {
        printf "],\"idempotency_key\":\"%s\"}\n", key
      } else {
        printf "]}\n"
      }
    }
  ' >"$out_file"
}

extract_task_ids() {
  local file="$1"
  local ids
  ids="$(grep -oE "\"task_id\"[[:space:]]*:[[:space:]]*\"${UUID_RE}\"" "$file" | grep -oE "${UUID_RE}" || true)"
  if [ -z "$ids" ]; then
    ids="$(grep -oE "\"id\"[[:space:]]*:[[:space:]]*\"${UUID_RE}\"" "$file" | grep -oE "${UUID_RE}" || true)"
  fi
  if [ -n "$ids" ]; then
    printf '%s\n' "$ids"
  fi
}

start_flowcore() {
  local log_file="$1"
  ACTIVE_LOG="$log_file"
  "$WORK_DIR/flowcore" >"$log_file" 2>&1 &
  SERVER_PID=$!
}

stop_flowcore() {
  if [ -z "$SERVER_PID" ]; then
    fail "stop_flowcore called without active SERVER_PID"
  fi
  kill -INT "$SERVER_PID"
  if ! wait "$SERVER_PID"; then
    SERVER_PID=""
    fail "flowcore exited non-zero on SIGINT"
  fi
  SERVER_PID=""
}

verify_job_summary() {
  local job_id="$1"
  local out_file="$2"
  local code
  code="$(http_get "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs/${job_id}" "$out_file")"
  assert_eq "$code" "200" "GET /v1/jobs/${job_id} HTTP status"
  assert_eq "$(json_get_str "$out_file" "job_id")" "$job_id" "GET /v1/jobs/{id} job_id"
  assert_eq "$(json_get_str "$out_file" "status")" "queued" "GET /v1/jobs/{id} status"
  assert_eq "$(json_get_scalar "$out_file" "total_tasks")" "1000" "GET /v1/jobs/{id} total_tasks"
  assert_eq "$(json_get_scalar "$out_file" "queued_tasks")" "1000" "GET /v1/jobs/{id} queued_tasks"
  assert_eq "$(json_get_scalar "$out_file" "running_tasks")" "0" "GET /v1/jobs/{id} running_tasks"
  assert_eq "$(json_get_scalar "$out_file" "retry_wait_tasks")" "0" "GET /v1/jobs/{id} retry_wait_tasks"
  assert_eq "$(json_get_scalar "$out_file" "succeeded_tasks")" "0" "GET /v1/jobs/{id} succeeded_tasks"
  assert_eq "$(json_get_scalar "$out_file" "failed_tasks")" "0" "GET /v1/jobs/{id} failed_tasks"
  assert_zero_number "$(json_get_scalar "$out_file" "progress_percent")" "GET /v1/jobs/{id} progress_percent"
}

RUN_TAG="${COMPOSE_PROJECT_NAME}"
IDEM_KEY_1="phase03-demo-1000-${RUN_TAG}"
IDEM_KEY_2="phase03-demo-concurrent-${RUN_TAG}"

printf 'Demo Compose project: %s\n' "$COMPOSE_PROJECT_NAME"
printf 'Demo database URL: postgres://flowcore:***@127.0.0.1:%s/flowcore?sslmode=disable\n' "$FLOWCORE_DB_PORT"
printf 'Demo listen address: %s\n' "$FLOWCORE_LISTEN_ADDR"

printf '[1/22] Building cmd/flowcore and cmd/migrate and starting isolated PostgreSQL 18.7...\n'
go build -o "$WORK_DIR/flowcore" ./cmd/flowcore
go build -o "$WORK_DIR/migrate" ./cmd/migrate
docker compose up -d --wait --wait-timeout 90 postgres
wait_for_pg_isready

printf '[2/22] Running cmd/migrate to apply database migrations...\n'
"$WORK_DIR/migrate"

printf '[3/22] Starting flowcore on %s...\n' "$FLOWCORE_LISTEN_ADDR"
start_flowcore "$WORK_DIR/flowcore_run1.log"

printf '[4/22] Verifying /health/live=200 and /health/ready=200...\n'
wait_for_health /health/live 200 alive "" 15
wait_for_health /health/ready 200 ready "" 15

printf '[5/22] Generating 1,000-task payload and submitting POST /v1/jobs...\n'
build_tasks_payload "$WORK_DIR/job1_payload.json" "$IDEM_KEY_1" 1000 0 0
CODE="$(http_post_json "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs" "$WORK_DIR/job1_payload.json" "$WORK_DIR/job1_create.json")"
assert_eq "$CODE" "201" "POST /v1/jobs initial create HTTP status"
JOB_ID="$(json_get_str "$WORK_DIR/job1_create.json" "job_id")"
assert_uuid "$JOB_ID" "POST /v1/jobs initial job_id"
assert_eq "$(json_get_str "$WORK_DIR/job1_create.json" "idempotency_key")" "$IDEM_KEY_1" "POST /v1/jobs idempotency_key"
assert_eq "$(json_get_str "$WORK_DIR/job1_create.json" "status")" "queued" "POST /v1/jobs status"
assert_eq "$(json_get_scalar "$WORK_DIR/job1_create.json" "task_count")" "1000" "POST /v1/jobs task_count"
assert_eq "$(json_get_scalar "$WORK_DIR/job1_create.json" "deduplicated")" "false" "POST /v1/jobs deduplicated"
printf '  Created job_id=%s (HTTP 201, task_count=1000)\n' "$JOB_ID"

printf '[6/22] Confirming 1 job row and 1,000 queued task rows in PostgreSQL...\n'
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.jobs WHERE id = '${JOB_ID}'::uuid AND idempotency_key = '${IDEM_KEY_1}'")" "1" "DB job count"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${JOB_ID}'::uuid AND status = 'queued'")" "1000" "DB queued task count"

printf '[7/22] Verifying GET /v1/jobs/{id} summary counts and unknown UUID 404...\n'
verify_job_summary "$JOB_ID" "$WORK_DIR/job1_get.json"
UNKNOWN_CODE="$(http_get "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs/ffffffff-ffff-ffff-ffff-ffffffffffff" "$WORK_DIR/job_unknown.json")"
assert_eq "$UNKNOWN_CODE" "404" "GET /v1/jobs/unknown-uuid HTTP status"

printf '[8/22] Iterating GET /v1/jobs/{id}/tasks?limit=200 via cursor pagination...\n'
: >"$WORK_DIR/all_task_ids.txt"
CURSOR=""
PAGES=0
while :; do
  if [ -n "$CURSOR" ]; then
    PAGE_URL="http://${FLOWCORE_LISTEN_ADDR}/v1/jobs/${JOB_ID}/tasks?limit=200&cursor=${CURSOR}"
  else
    PAGE_URL="http://${FLOWCORE_LISTEN_ADDR}/v1/jobs/${JOB_ID}/tasks?limit=200"
  fi
  PAGE_FILE="$WORK_DIR/tasks_page_${PAGES}.json"
  PAGE_CODE="$(http_get "$PAGE_URL" "$PAGE_FILE")"
  assert_eq "$PAGE_CODE" "200" "GET /v1/jobs/{id}/tasks page $((PAGES + 1)) HTTP status"
  assert_eq "$(json_get_str "$PAGE_FILE" "job_id")" "$JOB_ID" "GET /v1/jobs/{id}/tasks page $((PAGES + 1)) job_id"

  extract_task_ids "$PAGE_FILE" >"$WORK_DIR/page_ids.txt"
  PAGE_COUNT="$(wc -l <"$WORK_DIR/page_ids.txt" | tr -d ' ')"
  assert_eq "$PAGE_COUNT" "200" "GET /v1/jobs/{id}/tasks page $((PAGES + 1)) task count"
  cat "$WORK_DIR/page_ids.txt" >>"$WORK_DIR/all_task_ids.txt"
  PAGES=$((PAGES + 1))

  HAS_MORE="$(json_get_scalar "$PAGE_FILE" "has_more")"
  if [ "$HAS_MORE" = "false" ]; then
    break
  elif [ "$HAS_MORE" = "true" ]; then
    NEXT_CURSOR="$(json_get_str "$PAGE_FILE" "next_cursor")"
    if [ -z "$NEXT_CURSOR" ]; then
      fail "page ${PAGES} had has_more=true but empty next_cursor"
    fi
    CURSOR="$NEXT_CURSOR"
  else
    fail "page ${PAGES} had unexpected has_more='${HAS_MORE}'"
  fi

  if [ "$PAGES" -gt 10 ]; then
    fail "pagination exceeded expected 5 pages"
  fi
done

printf '[9/22] Asserting 5 pages and 1,000 unique task IDs across cursor pagination...\n'
assert_eq "$PAGES" "5" "pagination page count"
TOTAL_IDS="$(wc -l <"$WORK_DIR/all_task_ids.txt" | tr -d ' ')"
UNIQUE_IDS="$(sort -u "$WORK_DIR/all_task_ids.txt" | wc -l | tr -d ' ')"
assert_eq "$TOTAL_IDS" "1000" "total paginated task IDs"
assert_eq "$UNIQUE_IDS" "1000" "unique paginated task IDs"

printf '[10/22] Repeating identical POST /v1/jobs (idempotent replay)...\n'
REPLAY_CODE="$(http_post_json "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs" "$WORK_DIR/job1_payload.json" "$WORK_DIR/job1_replay1.json")"
assert_eq "$REPLAY_CODE" "200" "identical replay HTTP status"
assert_eq "$(json_get_str "$WORK_DIR/job1_replay1.json" "job_id")" "$JOB_ID" "identical replay job_id"
assert_eq "$(json_get_scalar "$WORK_DIR/job1_replay1.json" "deduplicated")" "true" "identical replay deduplicated"
assert_eq "$(json_get_scalar "$WORK_DIR/job1_replay1.json" "task_count")" "1000" "identical replay task_count"

printf '[11/22] Repeating equivalent POST /v1/jobs with reordered JSON keys...\n'
build_tasks_payload "$WORK_DIR/job1_reordered.json" "$IDEM_KEY_1" 1000 1 0
REORDER_CODE="$(http_post_json "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs" "$WORK_DIR/job1_reordered.json" "$WORK_DIR/job1_replay2.json")"
assert_eq "$REORDER_CODE" "200" "reordered-key replay HTTP status"
assert_eq "$(json_get_str "$WORK_DIR/job1_replay2.json" "job_id")" "$JOB_ID" "reordered-key replay job_id"
assert_eq "$(json_get_scalar "$WORK_DIR/job1_replay2.json" "deduplicated")" "true" "reordered-key replay deduplicated"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = '${IDEM_KEY_1}'")" "1" "DB job count after replays"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${JOB_ID}'::uuid")" "1000" "DB task count after replays"

printf '[12/22] Submitting conflicting payload on same idempotency_key (expect 409)...\n'
build_tasks_payload "$WORK_DIR/job1_conflict.json" "$IDEM_KEY_1" 1000 0 10000
CONFLICT_CODE="$(http_post_json "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs" "$WORK_DIR/job1_conflict.json" "$WORK_DIR/job1_conflict_resp.json")"
assert_eq "$CONFLICT_CODE" "409" "conflicting payload HTTP status"
assert_eq "$(json_get_str "$WORK_DIR/job1_conflict_resp.json" "code")" "idempotency_conflict" "conflicting payload error.code"

printf '[13/22] Confirming zero extra DB rows after 409 conflict...\n'
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.jobs WHERE idempotency_key = '${IDEM_KEY_1}'")" "1" "DB job count after 409"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${JOB_ID}'::uuid")" "1000" "DB task count after 409"

printf '[14/22] Firing 10 concurrent duplicate POST /v1/jobs requests...\n'
build_tasks_payload "$WORK_DIR/job2_payload.json" "$IDEM_KEY_2" 10 0 0
CONC_PIDS=""
for i in $(seq 1 10); do
  (
    code="$(http_post_json "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs" "$WORK_DIR/job2_payload.json" "$WORK_DIR/conc_${i}.json")"
    printf '%s\n' "$code" >"$WORK_DIR/conc_${i}.code"
  ) &
  CONC_PIDS="$CONC_PIDS $!"
done
for pid in $CONC_PIDS; do
  wait "$pid"
done

printf '[15/22] Asserting 10 concurrent responses share 1 job_id and DB has 1 job + 10 tasks...\n'
COUNT_201=0
COUNT_200=0
JOB_ID_2=""
for i in $(seq 1 10); do
  c="$(tr -d '\r\n' <"$WORK_DIR/conc_${i}.code")"
  if [ "$c" = "201" ]; then
    COUNT_201=$((COUNT_201 + 1))
    assert_eq "$(json_get_scalar "$WORK_DIR/conc_${i}.json" "deduplicated")" "false" "concurrent request ${i} (201) deduplicated"
  elif [ "$c" = "200" ]; then
    COUNT_200=$((COUNT_200 + 1))
    assert_eq "$(json_get_scalar "$WORK_DIR/conc_${i}.json" "deduplicated")" "true" "concurrent request ${i} (200) deduplicated"
  else
    fail "concurrent request ${i} returned unexpected HTTP ${c}"
  fi
  jid="$(json_get_str "$WORK_DIR/conc_${i}.json" "job_id")"
  assert_uuid "$jid" "concurrent request ${i} job_id"
  if [ -z "$JOB_ID_2" ]; then
    JOB_ID_2="$jid"
  else
    assert_eq "$jid" "$JOB_ID_2" "concurrent request ${i} job_id consistency"
  fi
done
assert_eq "$COUNT_201" "1" "concurrent HTTP 201 count"
assert_eq "$COUNT_200" "9" "concurrent HTTP 200 count"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.jobs WHERE id = '${JOB_ID_2}'::uuid AND idempotency_key = '${IDEM_KEY_2}'")" "1" "DB concurrent job count"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${JOB_ID_2}'::uuid AND status = 'queued'")" "10" "DB concurrent task count"

printf '[16/22] Gracefully terminating and restarting flowcore...\n'
stop_flowcore
start_flowcore "$WORK_DIR/flowcore_run2.log"

printf '[17/22] Verifying /health/ready=200 and GET /v1/jobs/{id} persistence across flowcore restart...\n'
wait_for_health /health/ready 200 ready "" 15
verify_job_summary "$JOB_ID" "$WORK_DIR/job1_after_restart.json"

printf '[18/22] Stopping PostgreSQL and verifying /health/ready=503 (database_unavailable)...\n'
docker compose stop postgres
wait_for_health /health/ready 503 not_ready database_unavailable 20
wait_for_health /health/live 200 alive "" 10

printf '[19/22] Restarting PostgreSQL and waiting for /health/ready=200 recovery...\n'
docker compose start postgres
wait_for_pg_isready
wait_for_health /health/ready 200 ready "" 25

printf '[20/22] Verifying GET /v1/jobs/{id} still returns 1,000 queued tasks after DB outage...\n'
verify_job_summary "$JOB_ID" "$WORK_DIR/job1_after_pg_outage.json"

printf '[21/22] Repeating identical POST /v1/jobs after DB recovery (expect 200, zero extra rows)...\n'
RECOVER_REPLAY_CODE="$(http_post_json "http://${FLOWCORE_LISTEN_ADDR}/v1/jobs" "$WORK_DIR/job1_payload.json" "$WORK_DIR/job1_replay_after_outage.json")"
assert_eq "$RECOVER_REPLAY_CODE" "200" "post-outage replay HTTP status"
assert_eq "$(json_get_str "$WORK_DIR/job1_replay_after_outage.json" "job_id")" "$JOB_ID" "post-outage replay job_id"
assert_eq "$(json_get_scalar "$WORK_DIR/job1_replay_after_outage.json" "deduplicated")" "true" "post-outage replay deduplicated"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.jobs")" "2" "total DB jobs after recovery"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${JOB_ID}'::uuid")" "1000" "DB task count for job 1 after recovery"
assert_eq "$(psql_scalar "SELECT count(*) FROM flowcore.tasks WHERE job_id = '${JOB_ID_2}'::uuid")" "10" "DB task count for job 2 after recovery"

printf '[22/22] Sending SIGINT for clean shutdown, checking 0 leaked PG sessions, and tearing down...\n'
stop_flowcore
LEFTOVER_CONNS=""
for _ in $(seq 1 15); do
  LEFTOVER_CONNS="$(psql_scalar "SELECT count(*) FROM pg_stat_activity WHERE datname = 'flowcore' AND application_name = 'flowcore'")"
  if [ "$LEFTOVER_CONNS" = "0" ]; then
    break
  fi
  sleep 0.2
done
assert_eq "$LEFTOVER_CONNS" "0" "pg_stat_activity leftover flowcore connections"

docker compose down -v
CLEANED_UP=1
rm -rf "$WORK_DIR"
printf 'PASS: Phase 03 22-step demo completed cleanly with no leaked processes, connections, or volumes.\n'
