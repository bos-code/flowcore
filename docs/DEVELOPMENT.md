# Development

Use Git and Go `1.27.4` (matching `go.mod`); the module currently uses no external Go dependencies. Install Docker Compose or native PostgreSQL 18 (with `psql` on `PATH`) for persistence and migration work.

## Standard checks

```sh
gofmt -w .
go vet ./...
go test ./...
go build ./...
```

On Linux/macOS, also run `go test -race ./...`. `Makefile` targets (`fmt`, `lint`, `test`, `build`, `dev`) wrap these commands (`make fmt` runs `gofmt -w .`). Do not commit `.env`.

## Database & integration testing

- **Containerized (Linux/CI)**: `bash scripts/postgres-integration.sh` starts an isolated Compose project (`COMPOSE_PROJECT_NAME="flowcore-test-..."`) on `127.0.0.1:55432`, creates `flowcore_test`, runs `go test -tags=integration ./migrations -count=1 -v`, restarts PostgreSQL, re-runs `go run ./cmd/migrate`, verifies committed row counts (`1|1|1|1`), and tears down only its own Compose resources (`docker compose down -v`).
- **Native PostgreSQL 18 (Windows/local)**: Initialize a disposable cluster (e.g., `initdb -D E:\flowcore-pg18 -U flowcore -A trust -E UTF8 --locale=C`), configure `listen_addresses = '127.0.0.1'` and `port = 55432`, start with `pg_ctl`, create `flowcore_test`, set `PGHOST=127.0.0.1`, `PGPORT=55432`, `PGUSER=flowcore`, `PGDATABASE=flowcore_test`, `FLOWCORE_INTEGRATION_TEST=1`, ensure `psql` is on `PATH`, and run `go test -tags=integration ./migrations -count=1 -v`.
- **Applying migrations manually**: Export `PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE` (and `.pgpass` or `PGPASSWORD` if required) and run `go run ./cmd/migrate`.

`cmd/flowcore` remains scaffold-only (loopback health endpoints with `/health/ready` returning `503 engine_not_configured`) until the store, engine, and worker phases are implemented.
