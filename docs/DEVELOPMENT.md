# Development

Use Git and a supported patched Go release; install Docker Compose or native PostgreSQL for persistence work. The scaffold uses no external Go dependencies. Run gofmt -w cmd internal; go vet ./...; go test ./...; go build ./...; go test -race ./... where supported. Make targets are optional; direct Go commands work on Windows. Do not commit .env. Database startup, migrations and actual worker execution remain pending. The temporary module minimum must be raised before engine implementation.
