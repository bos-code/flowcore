# Phase 04 owner-machine evidence

**16 December 2026 · Intel Core i9-9880H, 16 GiB · macOS x86-64 · Go 1.27.5 · disposable local PostgreSQL 16.16.** The unchanged engine was `fe1690f52c248eb280cbf0c7f518b4dc012d7445`. PostgreSQL 18.7 CI is a separate gate; these are local Phase 04 results, not full PostgreSQL 16 support qualification.

## Functional recovery (M01)

Ran [the unmodified script](../../scripts/phase04-m01.sh) against the disposable server with two independent workers, four handler slots per worker. Each run killed and restarted one worker, paused the other beyond its lease, and restarted the coordinator. The independent SQL/effect checks found no lost tasks or duplicated test effects.

| Local round | Duration (s) | Succeeded | Intentional failures | Checks passed |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 27.756 | 950 | 50 | 16/16 |
| 2 | 26.607 | 950 | 50 | 16/16 |
| 3 | 26.617 | 950 | 50 | 16/16 |

See the [three prior hosted repetitions](https://github.com/bos-code/flowcore/actions/runs/49090507204) and [raw local data](phase04-mac-2026-12-16/). The handler itself made the test effect idempotent; this does not make arbitrary external writes exactly once.

## P7 and closeout

See [the benchmark setup and results](../BENCHMARKS.md#phase-04-worker-execution-mac-baseline). The 50,000-task run measures claims with queued work present, not end-to-end completion of the backlog. The [1,000,000-task goal](../../ROADMAP.md#capacity-goal-1000000-tasks) is future qualification. Phase 04 does not implement cancellation, per-task timeouts, or production workload acceptance.
