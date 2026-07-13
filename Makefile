PKG := ./...

.PHONY: help test test-integration bench cover lint tidy run-gateway example \
        docker-build compose-up compose-down

help: ## List targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | \
		awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

test: ## Unit tests with the race detector
	go test -race -covermode=atomic $(PKG)

test-integration: ## Integration tests against a real Redis (REDIS_ADDR)
	go test -race -tags=integration $(PKG)

bench: ## Run benchmarks
	go test -run='^$$' -bench=. -benchmem $(PKG)

cover: ## HTML coverage report
	go test -covermode=atomic -coverprofile=cover.out $(PKG)
	go tool cover -html=cover.out -o cover.html

lint: ## golangci-lint + govulncheck
	golangci-lint run
	govulncheck $(PKG)

tidy: ## Tidy modules
	go mod tidy

run-gateway: ## Run the demo gateway (needs UPSTREAM_URL)
	UPSTREAM_URL=$${UPSTREAM_URL:-http://localhost:9999} go run ./cmd/gateway

example: ## Run the library usage example
	go run ./examples/basic

docker-build: ## Build the gateway image
	docker build -t go-ratelimit-gateway:latest .

compose-up: ## Start gateway + redis + a demo upstream
	docker compose up --build

compose-down: ## Stop the stack
	docker compose down -v
