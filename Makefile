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
# The HTTP suite: builds and starts the Go coordinator and storage nodes.
test-integration:
	python -m pytest tests/integration -q
go-build:
	go build -o bin/ ./cmd/...
lint:
	python -m ruff check .
	test -z "$$(gofmt -l cmd internal)" || { gofmt -l cmd internal; exit 1; }
	go vet ./...
