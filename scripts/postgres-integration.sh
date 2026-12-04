#!/usr/bin/env bash
set -euo pipefail
# CI/disposable database only; isolate Compose resources by project name.
export COMPOSE_PROJECT_NAME="flowcore-test-${GITHUB_RUN_ID:-$$}-${GITHUB_RUN_ATTEMPT:-1}"
export FLOWCORE_DB_PASSWORD=flowcore_ci_synthetic_only
export FLOWCORE_DB_PORT=55432
export PGHOST=127.0.0.1 PGPORT=55432 PGUSER=flowcore
export PGDATABASE=flowcore_test PGPASSWORD="$FLOWCORE_DB_PASSWORD"
export PGCONNECT_TIMEOUT=5 FLOWCORE_INTEGRATION_TEST=1
export LC_ALL=C
trap 'docker compose down -v' EXIT
docker compose up -d --wait --wait-timeout 90 postgres
docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U flowcore -d flowcore -c 'CREATE DATABASE flowcore_test'
psql -X -w -v ON_ERROR_STOP=1 -c 'SELECT version()'
go test -tags=integration ./migrations -count=1 -v
before="$(psql -X -w -At -v ON_ERROR_STOP=1 -c 'SELECT pg_postmaster_start_time()')"
docker compose restart postgres
docker compose up -d --wait --wait-timeout 90 postgres
after="$(psql -X -w -At -v ON_ERROR_STOP=1 -c 'SELECT pg_postmaster_start_time()')"
test "$before" != "$after"
go run ./cmd/migrate
actual="$(psql -X -w -At -v ON_ERROR_STOP=1 -c "SELECT (SELECT count(*) FROM flowcore.schema_migrations), (SELECT count(*) FROM flowcore.jobs WHERE idempotency_key='integration-seed'), (SELECT count(*) FROM flowcore.tasks), (SELECT count(*) FROM flowcore.task_attempts)")"
test "$actual" = '1|1|1|1'
printf 'PASS PostgreSQL restart and committed data preservation: %s\n' "$actual"
