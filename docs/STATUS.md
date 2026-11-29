# Status — November 29, 2026

Scaffold only: HTTP server, loopback validation, health endpoints, basic tests, proposed Compose and CI. No persistent queue, worker, migrations, job API or benchmark. Readiness intentionally returns 503. Canonical repository bos-code/flowcore confirmed. Supported-toolchain CI and PostgreSQL verification pending. Local starter uses Go 1.23.2; do not deploy. License, actual development environment and integration diagnosis remain open.

First checkpoint December 4: prove durable execution with two workers and 1,000 tasks. No engine acceptance criterion has been verified.
