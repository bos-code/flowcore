#!/usr/bin/env bash
set -euo pipefail

# CI Phase 03 durable job acceptance verification against an isolated PostgreSQL 18.7 Compose project.
# Delegates the full 22-step compiled-binary HTTP + PostgreSQL verification to scripts/phase03-demo.sh
# so CI and local operators share one strict, non-skipping acceptance suite without duplicating logic.
# Note: Go `-tags=integration` packages (./migrations, ./internal/store/postgres, ./internal/api, ./internal/engine, ./cmd/flowcore, ./cmd/worker)
# are executed with zero-skip enforcement by scripts/phase02-ci-integration.sh in the same CI job.

SCRIPT_DIR="$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)"
REPO_ROOT="$(CDPATH='' cd -- "${SCRIPT_DIR}/.." && pwd)"
cd "$REPO_ROOT"

export FLOWCORE_DEMO_PROJECT="${FLOWCORE_DEMO_PROJECT:-flowcore-p3-test-${GITHUB_RUN_ID:-$$}-${GITHUB_RUN_ATTEMPT:-1}}"
export FLOWCORE_DB_PORT="${FLOWCORE_DB_PORT:-55432}"
export FLOWCORE_LISTEN_ADDR="${FLOWCORE_LISTEN_ADDR:-127.0.0.1:18080}"
export FLOWCORE_DB_PASSWORD="${FLOWCORE_DB_PASSWORD:-flowcore_ci_synthetic_only}"

printf '==> Running Phase 03 22-step durable job CI acceptance (%s on 127.0.0.1:%s)\n' \
  "$FLOWCORE_DEMO_PROJECT" "$FLOWCORE_DB_PORT"
bash "${SCRIPT_DIR}/phase03-demo.sh"
printf 'PASS Phase 03 durable job CI acceptance\n'
