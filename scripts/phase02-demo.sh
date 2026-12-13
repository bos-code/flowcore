#!/usr/bin/env bash
set -euo pipefail

# Reproducible Phase 02 local operator demo:
# 1. Starts an isolated PostgreSQL 18.7 Compose instance (never touches developer volumes).
# 2. Starts flowcore before migrations -> /health/live=200, /health/ready=503 (schema_missing).
# 3. Applies migrations -> /health/ready transitions to 200 {"status":"ready"}.
# 4. Stops PostgreSQL -> /health/live=200, /health/ready=503 (database_unavailable).
# 5. Restarts PostgreSQL -> /health/ready recovers to 200 {"status":"ready"}.
# 6. Sends SIGINT for clean shutdown and tears down only the demo resources.

for cmd in go docker psql curl; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    printf 'ERROR: required tool %q not found on PATH\n' "$cmd" >&2
    exit 1
  fi
done

if ! docker compose version >/dev/null 2>&1; then
  printf 'ERROR: docker compose plugin is required\n' >&2
  exit 1
fi

export COMPOSE_PROJECT_NAME="${FLOWCORE_DEMO_PROJECT:-flowcore-demo-$$}"
export FLOWCORE_DB_PORT="${FLOWCORE_DB_PORT:-55433}"
export FLOWCORE_LISTEN_ADDR="${FLOWCORE_LISTEN_ADDR:-127.0.0.1:18080}"

if [ -z "${FLOWCORE_DB_PASSWORD:-}" ]; then
  if command -v openssl >/dev/null 2>&1; then
    FLOWCORE_DB_PASSWORD="$(openssl rand -hex 16)"
  else
    FLOWCORE_DB_PASSWORD="$(od -An -tx1 -N16 /dev/urandom | tr -d ' \n')"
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

WORK_DIR="$(mktemp -d)"
SERVER_PID=""
CLEANED_UP=0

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
  printf 'ERROR: PostgreSQL did not become ready via pg_isready\n' >&2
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
      printf 'ERROR: flowcore exited unexpectedly while polling %s\n' "$path" >&2
      cat "$WORK_DIR/flowcore.log" >&2 || true
      return 1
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

  printf 'ERROR: timed out waiting for %s == HTTP %s (%s/%s); last was HTTP %s %s\n' \
    "$path" "$expected_code" "$expected_status" "$expected_reason" "$last_code" "$last_body" >&2
  cat "$WORK_DIR/flowcore.log" >&2 || true
  return 1
}

printf 'Demo Compose project: %s\n' "$COMPOSE_PROJECT_NAME"
printf 'Demo database URL: postgres://flowcore:***@127.0.0.1:%s/flowcore?sslmode=disable\n' "$FLOWCORE_DB_PORT"
printf 'Demo listen address: %s\n' "$FLOWCORE_LISTEN_ADDR"

printf '[1/7] Building cmd/flowcore and cmd/migrate...\n'
go build -o "$WORK_DIR/flowcore" ./cmd/flowcore
go build -o "$WORK_DIR/migrate" ./cmd/migrate

printf '[2/7] Starting isolated PostgreSQL and waiting for pg_isready...\n'
docker compose up -d --wait --wait-timeout 90 postgres
wait_for_pg_isready

printf '[3/7] Starting flowcore BEFORE migrations...\n'
"$WORK_DIR/flowcore" >"$WORK_DIR/flowcore.log" 2>&1 &
SERVER_PID=$!
wait_for_health /health/live 200 alive "" 15
wait_for_health /health/ready 503 not_ready schema_missing 15

printf '[4/7] Running cmd/migrate and verifying automatic readiness transition...\n'
"$WORK_DIR/migrate"
wait_for_health /health/ready 200 ready "" 15

printf '[5/7] Stopping PostgreSQL to simulate database outage...\n'
docker compose stop postgres
wait_for_health /health/ready 503 not_ready database_unavailable 20
wait_for_health /health/live 200 alive "" 10

printf '[6/7] Restarting PostgreSQL and verifying automatic readiness recovery...\n'
docker compose start postgres
wait_for_pg_isready
wait_for_health /health/ready 200 ready "" 25

printf '[7/7] Sending SIGINT for clean shutdown and tearing down demo resources...\n'
kill -INT "$SERVER_PID"
if ! wait "$SERVER_PID"; then
  printf 'ERROR: flowcore exited non-zero on SIGINT\n' >&2
  cat "$WORK_DIR/flowcore.log" >&2 || true
  SERVER_PID=""
  exit 1
fi
SERVER_PID=""
docker compose down -v
CLEANED_UP=1
rm -rf "$WORK_DIR"
printf 'PASS: Phase 02 demo completed cleanly with no leaked processes or volumes.\n'
