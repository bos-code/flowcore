#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Use a disposable loopback PostgreSQL cluster. The benchmark creates and
# drops a randomly named database and never uses the supplied database itself.
: "${FLOWCORE_DATABASE_URL:?set a disposable local PostgreSQL DSN (CREATE DATABASE required)}"
for cmd in go psql ps; do command -v "$cmd" >/dev/null; done
parent="${FLOWCORE_BENCH_REPORT_DIR:-${TMPDIR:-/tmp}}"
mkdir -p "$parent"
out=$(mktemp -d "$parent/flowcore-p7.XXXXXX")
export LC_ALL=C
printf 'Results: %s\n' "$out"
{
  printf 'UTC='; date -u '+%Y-%m-%dT%H:%M:%SZ'
  printf 'Revision='; git rev-parse HEAD
  uname -smr
  go version
  psql --version
  case "$(uname -s)" in
    Darwin) sysctl -n machdep.cpu.brand_string hw.memsize ;;
    Linux) grep -m 1 'model name' /proc/cpuinfo || true; grep -m 1 MemTotal /proc/meminfo ;;
  esac
} | tee "$out/environment.txt"
go test -tags m01 ./test/m01 -run '^TestPhase04Benchmark$' -count=1 -v -timeout 20m 2>&1 | tee "$out/benchmark.log"
