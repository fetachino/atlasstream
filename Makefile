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

.PHONY: help build run fmt fmt-check vet test test-race test-integration test-integration-race cover frontend-install frontend-build frontend-dev docker-up docker-down stack-up stack-down observability-up seed loadtest bench backup restore compose-check k8s-check clean

help: ## Show available targets
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_-]+:.*?## / {printf "  %-22s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Compile the server into bin/atlasstream
	$(GO) build -trimpath -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/atlasstream

run: ## Run the server with the local .env configuration
	$(GO) run ./cmd/atlasstream

fmt: ## Format Go sources
	$(GO) fmt ./...

fmt-check: ## Fail if any Go source is not gofmt-clean
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:" && gofmt -l . && exit 1)

vet: ## Run go vet
	$(GO) vet ./...

test: ## Run unit tests
	$(GO) test ./... -count=1

test-race: ## Run unit tests with the race detector
	$(GO) test -race ./... -count=1

test-integration: ## Run tests against local PostGIS and NATS
	ATLAS_TEST_DATABASE_URL=$${ATLAS_TEST_DATABASE_URL:-postgres://atlas:atlas@localhost:5432/atlasstream?sslmode=disable} \
	ATLAS_TEST_NATS_URL=$${ATLAS_TEST_NATS_URL:-nats://localhost:4222} \
	$(GO) test ./... -count=1

test-integration-race: ## Run integration tests with the race detector
	ATLAS_TEST_DATABASE_URL=$${ATLAS_TEST_DATABASE_URL:-postgres://atlas:atlas@localhost:5432/atlasstream?sslmode=disable} \
	ATLAS_TEST_NATS_URL=$${ATLAS_TEST_NATS_URL:-nats://localhost:4222} \
	$(GO) test -race ./... -count=1

cover: ## Write coverage profile and summary
	$(GO) test ./... -coverprofile=coverage.out -count=1
	$(GO) tool cover -func=coverage.out | tail -n 1

frontend-install: ## Install dashboard dependencies from the lockfile
	cd web && npm ci

frontend-build: ## Build the dashboard into web/dist
	cd web && npm run build

frontend-dev: ## Run the dashboard dev server
	cd web && npm run dev

docker-up: ## Start Postgres and NATS only
	docker compose up -d postgres nats

docker-down: ## Stop the local stack
	docker compose down

stack-up: ## Build and start the complete local stack
	docker compose --profile dashboard up -d --build

stack-down: ## Stop the complete local stack
	docker compose down

observability-up: ## Start the full stack plus Prometheus and Grafana
	docker compose --profile dashboard --profile observability up -d --build

seed: ## Load the Seattle demo dataset
	$(GO) run ./cmd/seed

loadtest: ## Run the load generator against a running API
	$(GO) run ./cmd/loadgen -url $${ATLAS_API_URL:-http://localhost:8080} -rate $${LOAD_RATE:-50} -duration $${LOAD_DURATION:-30s}

bench: ## Run reproducible pipeline microbenchmarks
	$(GO) test -run '^$$' -bench . -benchmem -count=5 ./internal/engine ./internal/domain ./internal/ingest

backup: ## Dump PostgreSQL to ./backups (requires pg_dump)
	sh scripts/backup.sh

restore: ## Restore a dump; requires BACKUP=path and ATLAS_RESTORE_CONFIRM=restore
	sh scripts/restore.sh $(BACKUP)

compose-check: ## Validate base and HA Compose configurations
	docker compose config --quiet
	docker compose -f compose.yaml -f compose.ha.yaml config --quiet

k8s-check: ## Render the Kubernetes kustomization
	kubectl kustomize deploy/k8s >/dev/null

clean: ## Remove build artifacts
	rm -rf bin coverage.out