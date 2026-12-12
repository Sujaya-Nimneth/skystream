SHELL := /bin/bash
GO ?= go
PKGS := ./...

.PHONY: help up down logs ps test lint bench fmt tidy ci

help:
	@echo "up      start Redpanda and ClickHouse"
	@echo "down    stop the stack and remove containers"
	@echo "logs    follow stack logs"
	@echo "test    run unit tests with the race detector"
	@echo "lint    gofmt check and go vet"
	@echo "bench   run benchmarks"
	@echo "ci      lint + test"

up:
	docker compose up -d --wait

down:
	docker compose down

logs:
	docker compose logs -f

ps:
	docker compose ps

test:
	$(GO) test -race $(PKGS)

lint:
	@out="$$(gofmt -l .)"; \
	if [ -n "$$out" ]; then echo "gofmt required for:"; echo "$$out"; exit 1; fi
	$(GO) vet $(PKGS)

bench:
	$(GO) test -run '^$$' -bench . -benchmem $(PKGS)

fmt:
	gofmt -w .

tidy:
	$(GO) mod tidy

ci: lint test
