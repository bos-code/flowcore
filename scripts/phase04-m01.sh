#!/usr/bin/env bash
set -euo pipefail

# Phase 04 M01 crash-recovery acceptance (docs/phases/PHASE_04.md §12.4).
#
# Runs test/m01 (build tag m01) FLOWCORE_M01_RUNS times in a row (default 3).
# Each run builds cmd/flowcore, cmd/worker and cmd/migrate, creates its own
# fresh database, submits 1,000 synthetic tasks, SIGKILLs one worker,
# SIGSTOPs the other past a lease, restarts the server, then reconciles from
# SQL and the effect store. Each run writes a JSON report; a run that fails or
# writes no report fails the script. Nothing is skipped.
#
# Database:
#   - default: an isolated PostgreSQL 18.7 Compose project, removed on exit.
#   - FLOWCORE_M01_EXISTING_DB=1 with FLOWCORE_DATABASE_URL set: use that
#     server instead (the role must be able to CREATE DATABASE). psql must be
#     on PATH either way, because cmd/migrate uses it.
#
# Reports go to FLOWCORE_M01_REPORT_DIR (default ./m01-reports).

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
REPO_ROOT="$(CDPATH='' cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$REPO_ROOT"

RUNS="${FLOWCORE_M01_RUNS:-3}"
REPORT_DIR="${FLOWCORE_M01_REPORT_DIR:-${REPO_ROOT}/m01-reports}"
USE_EXISTING="${FLOWCORE_M01_EXISTING_DB:-0}"

fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

for cmd in go psql; do
  command -v "$cmd" >/dev/null 2>&1 || fail "required tool $cmd not found on PATH"
done
case "$RUNS" in
  '' | *[!0-9]* | 0) fail "FLOWCORE_M01_RUNS must be a positive integer" ;;
esac

STARTED_COMPOSE=0
cleanup() {
  local exit_code=$?
  if [ "$STARTED_COMPOSE" -eq 1 ]; then
    docker compose down -v >/dev/null 2>&1 || true
  fi
  exit "$exit_code"
}
trap cleanup EXIT INT TERM

if [ "$USE_EXISTING" = "1" ]; then
  [ -n "${FLOWCORE_DATABASE_URL:-}" ] || fail "FLOWCORE_M01_EXISTING_DB=1 needs FLOWCORE_DATABASE_URL"
  printf '==> Using existing PostgreSQL from FLOWCORE_DATABASE_URL\n'
else
  command -v docker >/dev/null 2>&1 || fail "docker is required (or set FLOWCORE_M01_EXISTING_DB=1)"
  docker compose version >/dev/null 2>&1 || fail "docker compose plugin is required"
  export COMPOSE_PROJECT_NAME="${FLOWCORE_M01_PROJECT:-flowcore-m01-${GITHUB_RUN_ID:-$$}-${GITHUB_RUN_ATTEMPT:-1}}"
  # Port 0 lets Docker pick a free host port; a fixed port can collide with
  # an ephemeral client port on a busy runner.
  export FLOWCORE_DB_PORT="${FLOWCORE_DB_PORT:-0}"
  export FLOWCORE_DB_PASSWORD="${FLOWCORE_DB_PASSWORD:-flowcore_ci_synthetic_only}"
  # cleanup runs `docker compose down -v`, so refuse a project that already
  # has containers or volumes: only what this script created gets removed.
  if [ -n "$(docker compose ps -a -q 2>/dev/null)" ] ||
    [ -n "$(docker volume ls -q --filter "label=com.docker.compose.project=${COMPOSE_PROJECT_NAME}")" ]; then
    fail "Compose project ${COMPOSE_PROJECT_NAME} already has containers or volumes; set FLOWCORE_M01_PROJECT to a new name"
  fi
  STARTED_COMPOSE=1
  docker compose up -d --wait --wait-timeout 90 postgres
  mapped="$(docker compose port postgres 5432)" || fail "could not read the PostgreSQL host port"
  db_port="${mapped##*:}"
  case "$db_port" in
    '' | *[!0-9]*) fail "unexpected PostgreSQL port mapping: ${mapped}" ;;
  esac
  export FLOWCORE_DATABASE_URL="postgres://flowcore:${FLOWCORE_DB_PASSWORD}@127.0.0.1:${db_port}/flowcore?sslmode=disable"
  printf '==> PostgreSQL ready (%s on 127.0.0.1:%s)\n' "$COMPOSE_PROJECT_NAME" "$db_port"
fi
export LC_ALL=C

mkdir -p "$REPORT_DIR"
rm -f "$REPORT_DIR"/m01-run-*.json "$REPORT_DIR"/m01-run-*.log

for run in $(seq 1 "$RUNS"); do
  report="${REPORT_DIR}/m01-run-${run}.json"
  logfile="${REPORT_DIR}/m01-run-${run}.log"
  printf '==> M01 run %s of %s\n' "$run" "$RUNS"
  if ! FLOWCORE_M01_REPORT="$report" go test -tags m01 ./test/m01 -run '^TestM01Acceptance$' -count=1 -v -timeout 10m 2>&1 | tee "$logfile"; then
    fail "M01 run ${run} failed (see ${logfile} and ${report})"
  fi
  [ -s "$report" ] || fail "M01 run ${run} wrote no report"
  grep -q '"pass": true' "$report" || fail "M01 run ${run} report does not say pass"
  grep -q -- '--- PASS: TestM01Acceptance' "$logfile" || fail "M01 run ${run} did not report PASS"
  if grep -q -- '--- SKIP' "$logfile"; then
    fail "M01 run ${run} skipped"
  fi
done

printf 'PASS Phase 04 M01 crash-recovery acceptance: %s consecutive runs, reports in %s\n' "$RUNS" "$REPORT_DIR"
