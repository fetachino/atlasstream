SHELL := /bin/sh
GO ?= go
BINARY := bin/atlasstream
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
BUILD_DATE ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS := -s -w \
  -X github.com/fetachino/atlasstream/internal/version.Version=$(VERSION) \
  -X github.com/fetachino/atlasstream/internal/version.Commit=$(COMMIT) \
  -X github.com/fetachino/atlasstream/internal/version.BuildDate=$(BUILD_DATE)

.PHONY: help build run fmt vet test test-race test-integration cover frontend-install frontend-build frontend-dev docker-up docker-down observability-up seed loadtest bench clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Compile the server into bin/atlasstream
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/atlasstream

run: ## Run the server with the local .env configuration
	$(GO) run ./cmd/atlasstream

fmt: ## Format Go sources
	$(GO) fmt ./...

vet: ## Run go vet
	$(GO) vet ./...

test: ## Run unit tests
	$(GO) test ./... -count=1

test-race: ## Run unit tests with the race detector
	$(GO) test -race ./... -count=1

test-integration: ## Run integration tests against Docker services
	ATLAS_TEST_DATABASE_URL=$${ATLAS_TEST_DATABASE_URL:-postgres://atlas:atlas@localhost:5432/atlasstream_test?sslmode=disable} \
	ATLAS_TEST_NATS_URL=$${ATLAS_TEST_NATS_URL:-nats://localhost:4222} \
	$(GO) test -tags=integration ./... -count=1

cover: ## Write coverage profile and summary
	$(GO) test ./... -coverprofile=coverage.out -count=1
	$(GO) tool cover -func=coverage.out | tail -n 1

frontend-install: ## Install dashboard dependencies
	cd web && npm install

frontend-build: ## Build the dashboard into web/dist
	cd web && npm run build

frontend-dev: ## Run the dashboard dev server
	cd web && npm run dev

docker-up: ## Start Postgres and NATS
	docker compose up -d postgres nats

docker-down: ## Stop the local stack
	docker compose down

observability-up: ## Start the stack with Prometheus and Grafana
	docker compose --profile observability up -d --build

seed: ## Load the Seattle demo dataset
	$(GO) run ./cmd/seed

loadtest: ## Run the Go load generator (see loadtest/README.md)
	$(GO) run ./cmd/loadgen -rate 50 -duration 30s

bench: ## Run pipeline benchmarks
	$(GO) test -run '^$$' -bench . -benchmem ./internal/engine/

clean: ## Remove build artifacts
	rm -rf bin coverage.out
