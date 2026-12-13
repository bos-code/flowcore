#!/usr/bin/env bash
set -euo pipefail

# CI integration and outage/recovery check against an isolated PostgreSQL 18.7 Compose project.
# Never modifies or deletes developer volumes outside this script's COMPOSE_PROJECT_NAME.

export COMPOSE_PROJECT_NAME="flowcore-p2-test-${GITHUB_RUN_ID:-$$}-${GITHUB_RUN_ATTEMPT:-1}"
export FLOWCORE_DB_PASSWORD="flowcore_ci_synthetic_only"
export FLOWCORE_DB_PORT=55432
export PGHOST=127.0.0.1
export PGPORT=55432
export PGUSER=flowcore
export PGDATABASE=flowcore_test
export PGPASSWORD="$FLOWCORE_DB_PASSWORD"
export PGCONNECT_TIMEOUT=5
export FLOWCORE_DATABASE_URL="postgres://flowcore:${FLOWCORE_DB_PASSWORD}@127.0.0.1:${FLOWCORE_DB_PORT}/flowcore_test?sslmode=disable"
export FLOWCORE_DB_MAX_CONNS=10
export FLOWCORE_DB_MIN_CONNS=0
export FLOWCORE_DB_CONNECT_TIMEOUT=2s
export FLOWCORE_DB_QUERY_TIMEOUT=5s
export FLOWCORE_DB_HEALTH_TIMEOUT=2s
export FLOWCORE_DB_MAX_CONN_LIFETIME=30m
export FLOWCORE_DB_MAX_CONN_IDLE_TIME=5m
export FLOWCORE_DB_HEALTH_CHECK_PERIOD=5s
export FLOWCORE_INTEGRATION_TEST=1
export FLOWCORE_LISTEN_ADDR="${FLOWCORE_LISTEN_ADDR:-127.0.0.1:18080}"
export LC_ALL=C

WORK_DIR="$(mktemp -d)"
SERVER_PID=""

cleanup() {
  local exit_code=$?
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -TERM "$SERVER_PID" 2>/dev/null || true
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
trap cleanup EXIT

wait_for_pg_isready() {
  local dbname="$1"
  local attempts=45
  local i
  for i in $(seq 1 "$attempts"); do
    if docker compose exec -T postgres pg_isready -h 127.0.0.1 -U flowcore -d "$dbname" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  printf 'FAIL: PostgreSQL did not become ready for database %s\n' "$dbname" >&2
  return 1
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
      printf 'FAIL: flowcore process exited unexpectedly while polling %s\n' "$path" >&2
      cat "$WORK_DIR/flowcore.log" >&2 || true
      return 1
    fi
    last_code="$(http_get "$url" "$body_file")"
    last_body="$(cat "$body_file" 2>/dev/null || true)"
    if [ "$last_code" = "$expected_code" ] && printf '%s' "$last_body" | grep -Eq "\"status\"[[:space:]]*:[[:space:]]*\"${expected_status}\""; then
      if [ -z "$expected_reason" ] || printf '%s' "$last_body" | grep -Eq "\"reason\"[[:space:]]*:[[:space:]]*\"${expected_reason}\""; then
        printf 'PASS %s -> HTTP %s %s\n' "$path" "$last_code" "$last_body"
        return 0
      fi
    fi
    sleep 0.5
  done

  printf 'FAIL: timed out waiting for %s == HTTP %s (%s/%s); last was HTTP %s %s\n' \
    "$path" "$expected_code" "$expected_status" "$expected_reason" "$last_code" "$last_body" >&2
  cat "$WORK_DIR/flowcore.log" >&2 || true
  return 1
}

run_integration_pkg() {
  local pkg="$1"
  local log_file
  log_file="$WORK_DIR/$(printf '%s' "$pkg" | tr '/.' '__').log"
  printf '==> Running FLOWCORE_INTEGRATION_TEST=1 for %s\n' "$pkg"
  if ! go test -tags=integration -count=1 -v "$pkg" | tee "$log_file"; then
    printf 'FAIL: go test failed for %s\n' "$pkg" >&2
    return 1
  fi
  if grep -qE '\[no test files\]|testing: warning: no tests to run' "$log_file"; then
    printf 'FAIL: no tests executed for %s\n' "$pkg" >&2
    return 1
  fi
  if grep -qE '(^|[[:space:]])--- SKIP:' "$log_file"; then
    printf 'FAIL: skipped test detected in %s\n' "$pkg" >&2
    return 1
  fi
  if ! grep -qE '^--- PASS:' "$log_file"; then
    printf 'FAIL: zero passing tests recorded for %s\n' "$pkg" >&2
    return 1
  fi
}

printf '==> Starting isolated PostgreSQL 18.7 (%s on 127.0.0.1:%s)\n' "$COMPOSE_PROJECT_NAME" "$FLOWCORE_DB_PORT"
docker compose up -d --wait --wait-timeout 90 postgres
wait_for_pg_isready flowcore

docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U flowcore -d flowcore -c 'CREATE DATABASE flowcore_test'
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U flowcore -d flowcore -c 'CREATE DATABASE flowcore_demo'
psql -X -w -v ON_ERROR_STOP=1 -c 'SELECT version()'

run_integration_pkg ./migrations
run_integration_pkg ./internal/store/postgres
run_integration_pkg ./internal/api
run_integration_pkg ./internal/engine
run_integration_pkg ./cmd/flowcore
run_integration_pkg ./cmd/worker

printf '==> Building flowcore and migrate for outage/restart recovery check\n'
go build -o "$WORK_DIR/flowcore" ./cmd/flowcore
go build -o "$WORK_DIR/migrate" ./cmd/migrate

export PGDATABASE=flowcore_demo
export FLOWCORE_DATABASE_URL="postgres://flowcore:${FLOWCORE_DB_PASSWORD}@127.0.0.1:${FLOWCORE_DB_PORT}/flowcore_demo?sslmode=disable"
printf '==> Starting flowcore against unmigrated DB (postgres://flowcore:***@127.0.0.1:%s/flowcore_demo?sslmode=disable)\n' "$FLOWCORE_DB_PORT"

"$WORK_DIR/flowcore" >"$WORK_DIR/flowcore.log" 2>&1 &
SERVER_PID=$!

wait_for_health /health/live 200 alive "" 15
wait_for_health /health/ready 503 not_ready schema_missing 15

printf '==> Applying migrations\n'
"$WORK_DIR/migrate"
wait_for_health /health/ready 200 ready "" 15

printf '==> Simulating PostgreSQL outage\n'
docker compose stop postgres
wait_for_health /health/ready 503 not_ready database_unavailable 20
wait_for_health /health/live 200 alive "" 10

printf '==> Restarting PostgreSQL and verifying recovery\n'
docker compose start postgres
wait_for_pg_isready flowcore_demo
wait_for_health /health/ready 200 ready "" 25

printf '==> Sending SIGINT for graceful shutdown\n'
kill -INT "$SERVER_PID"
if ! wait "$SERVER_PID"; then
  printf 'FAIL: flowcore exited non-zero on SIGINT\n' >&2
  cat "$WORK_DIR/flowcore.log" >&2 || true
  SERVER_PID=""
  exit 1
fi
SERVER_PID=""
printf 'PASS Phase 02 PostgreSQL integration and outage/restart recovery\n'
