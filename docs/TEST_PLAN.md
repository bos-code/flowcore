# Test plan

Scaffold: address validation including wildcard rejection, health response body/status, unimplemented job endpoint, formatting, vet, build, unit tests, race test and process smoke.

Week 1 (not run): 100/1,000 tasks persisted; identical and conflicting submission keys; concurrent workers; temporary and permanent failures; exhausted retries; kill worker and expire lease; stale completion rejection; server restart; commit-before-ack idempotent effect; malformed/oversized requests; heartbeat renewal; mixed outcome counts; database outage; repeat acknowledgment; bounded concurrency.

Use real PostgreSQL with isolated synthetic data. Assert independent database counts and effect uniqueness, not only API status. Record command, commit, OS, Go/DB versions, exit status and raw output. Do not mark integration tests passed if skipped. Report pass/fail/not run individually.
