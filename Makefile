.PHONY: up down logs test test-integration go-build lint
up:
	docker compose up -d --build
down:
	docker compose down
logs:
	docker compose logs -f --tail 30
# Unit tests: Python, then Go with the race detector.
test:
	python -m pytest tests/unit -q
	go test -race ./...
# The HTTP suite against the Go storage layer (what the images ship).
# STORAGE_LAYER_IMPL=python make test-integration runs it against Python.
test-integration:
	STORAGE_LAYER_IMPL=$${STORAGE_LAYER_IMPL:-go} python -m pytest tests/integration -q
go-build:
	go build -o bin/ ./cmd/...
lint:
	python -m ruff check .
	test -z "$$(gofmt -l cmd internal)" || { gofmt -l cmd internal; exit 1; }
	go vet ./...
