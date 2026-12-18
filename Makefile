SHELL := /bin/bash
GO ?= go
PKGS := ./...

.PHONY: help up down logs ps build test lint integration bench chaos fmt tidy ci

help:
	@echo "up      start Redpanda and ClickHouse"
	@echo "down    stop the stack and remove containers"
	@echo "logs    follow stack logs"
	@echo "build   compile all packages and binaries"
	@echo "test    run unit tests with the race detector"
	@echo "lint    gofmt, go vet, go mod tidy check, shell syntax"
	@echo "integration   run isolated Docker smoke tests"
	@echo "bench   run the load benchmark suite"
	@echo "chaos   run the failure-injection suite"
	@echo "ci      lint + build + unit, script, and dashboard tests"

up:
	docker compose up -d --wait

down:
	docker compose down

logs:
	docker compose logs -f

ps:
	docker compose ps

build:
	$(GO) build $(PKGS)

test:
	$(GO) test -race $(PKGS)

lint:
	@out="$$(gofmt -l .)"; \
	if [ -n "$$out" ]; then echo "gofmt required for:"; echo "$$out"; exit 1; fi
	$(GO) vet $(PKGS)
	$(GO) mod tidy -diff
	bash -n scripts/*.sh

integration:
	./scripts/integration.sh

bench:
	./scripts/bench.sh

chaos:
	./scripts/chaos_test.sh

fmt:
	gofmt -w .

tidy:
	$(GO) mod tidy

ci: lint build test
	bash scripts/check_test.sh
	node scripts/dashboard_test.js
