.PHONY: dev test lint build fmt

dev:
	go run ./cmd/flowcore

test:
	go test ./...

lint:
	go vet ./...

build:
	go build ./...

fmt:
	gofmt -w cmd internal
