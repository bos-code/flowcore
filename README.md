# FlowCore

Self-hostable durable background job and workflow execution infrastructure, built in Go.

[![CI](https://github.com/bos-code/flowcore/actions/workflows/ci.yml/badge.svg)](https://github.com/bos-code/flowcore/actions/workflows/ci.yml)

**Status: early development.** This is the foundation, not a usable job engine or a production release. No job submission, worker execution, persistence or recovery is implemented yet.

## Why FlowCore?

Applications should be able to submit long-running work, receive a tracking ID and recover interrupted tasks without rebuilding execution infrastructure. Intended use cases include bulk imports, reports, batch processing and multi-stage workflows.

## Architecture (target)

```mermaid
flowchart LR
  Client --> API[Go API server]
  API <--> DB[(PostgreSQL)]
  WorkerA[Worker A] <--> API
  WorkerB[Worker B] <--> API
  WorkerA --> Handler[Application handler]
  WorkerB --> Handler
```

The server coordinates work; workers execute application-defined handlers. PostgreSQL is the durable source of truth. Delivery will be at-least-once, not exactly-once. External side effects must be idempotent.

## Quick start: scaffold only

Use a supported patched Go toolchain. The temporary module minimum is Go 1.23 for offline scaffold verification; CI targets 1.27.4, pending actual CI confirmation. Do not deploy this prototype.

```sh
git clone https://github.com/bos-code/flowcore.git
cd flowcore
go test ./...
go vet ./...
go build ./...
go run ./cmd/flowcore
```

In a second terminal (use curl.exe on Windows):

```sh
curl -i http://127.0.0.1:8080/health/live
curl -i http://127.0.0.1:8080/health/ready
```

Expect HTTP 200 alive and HTTP 503 engine_not_configured. Stop with Ctrl+C. FLOWCORE_LISTEN_ADDR accepts literal loopback IPs only; no public exposure.

## Database preparation

Copy .env.example to .env, choose a unique local password, then run docker compose up -d postgres. The Compose database is not connected to the server yet and its startup is unverified. Native PostgreSQL is also acceptable.

## Development

Read [goals](docs/GOALS.md), [architecture](docs/ARCHITECTURE.md), [requirements](docs/REQUIREMENTS.md), [roadmap](ROADMAP.md), [API](docs/API.md), [testing](docs/TEST_PLAN.md), [status](docs/STATUS.md) and [contributing](CONTRIBUTING.md).

No performance claims or release tags exist. License selection is pending owner confirmation; public visibility is not permission to redistribute.
