# StreamCombiner developer entry points.
#   make up && make test     phase-0 gate: infra up, then every test
SHELL := /bin/bash
.DEFAULT_GOAL := help

COMPOSE     := docker compose -f deploy/docker-compose.yml
VCPKG_ROOT  ?= $(HOME)/vcpkg
# ci = optimized with asserts on (as in CI); PRESET=dev for a debug build.
PRESET      ?= ci
S3_ENDPOINT ?= http://localhost:4566
S3_BUCKET   ?= streamcombiner
export VCPKG_ROOT

CPP_SOURCES = $(shell find joiner -type f \( -name '*.h' -o -name '*.cc' \) 2>/dev/null)

.PHONY: help up down ps logs build test \
        cpp-configure cpp-build cpp-test go-build go-test test-smoke \
        purity proto proto-lint proto-breaking fmt fmt-check clean \
        e2e e2e-replay-diff e2e-zombie e2e-budget e2e-s3-outage e2e-redis-outage \
        e2e-stuck-partition e2e-future-ts e2e-retention-gap e2e-drain \
        app-up app-down reconcile bench perf-sweep aws-build aws-demo

help: ## Show targets
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-16s %s\n",$$1,$$2}'

# ---- Local infrastructure ---------------------------------------------------
up: ## Start Kafka, Redis, LocalStack; create topics, bucket, table
	$(COMPOSE) up -d --wait kafka redis localstack
	$(COMPOSE) run --rm kafka-init

down: ## Stop infra (and the app) and delete its volumes
	$(COMPOSE) --profile init --profile app down -v --remove-orphans

app-up: up ## Workers x3, live generator, dashboard on http://localhost:8080
	$(COMPOSE) --profile app up -d --build worker generator dashboard

app-down: ## Stop the app profile (infra keeps running)
	$(COMPOSE) --profile app stop worker generator dashboard
	$(COMPOSE) --profile app rm -f worker generator dashboard

reconcile: ## Reconcile a run: make reconcile RUN=dev
	go run ./reconcile/cmd/reconcile --endpoint $(S3_ENDPOINT) --run-id $(or $(RUN),dev)

ps: ## Show infra containers
	$(COMPOSE) ps

logs: ## Tail infra logs
	$(COMPOSE) logs -f --tail=100

# ---- Build and test -----------------------------------------------------------
build: cpp-build go-build ## Build C++ and Go

test: purity cpp-test go-test test-smoke ## All tests (needs `make up`)
test: export SC_REDIS_ADDR = localhost:6379 # runs the Redis spend script test

cpp-configure:
	cd joiner && cmake --preset $(PRESET)

cpp-build: cpp-configure ## Build the C++ joiner
	cmake --build build/$(PRESET)

cpp-test: cpp-build ## C++ unit, property and simulation tests
	cd joiner && ctest --preset $(PRESET)

bench: ## Core benchmarks (release build; HANDOFF.md 10.4)
	cd joiner && cmake --preset release
	cmake --build build/release --target core_bench
	build/release/bench/core_bench $(BENCH_ARGS)

perf-sweep: cpp-build ## Live load test + N/T/K SLO sweep, ~2 h (needs `make up`)
	tests/perf/sweep.sh

aws-build: ## Images and reconcile Lambda for deploy/terraform (arm64)
	docker compose -f deploy/docker-compose.yml --profile app build worker generator
	@for i in streamcombiner-worker streamcombiner-go; do \
	  a=$$(docker image inspect -f '{{.Architecture}}' $$i); \
	  [ "$$a" = arm64 ] || { echo "$$i is $$a; the instances are arm64 (Graviton)"; exit 1; }; \
	done
	mkdir -p build/aws
	docker save streamcombiner-worker streamcombiner-go | gzip > build/aws/images.tar.gz
	GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -tags lambda.norpc -o build/aws/bootstrap ./reconcile/cmd/reconcile-lambda
	cd build/aws && rm -f reconcile-lambda.zip && zip -q reconcile-lambda.zip bootstrap

aws-demo: ## Phase 6 demo on the applied stack: chaos, injected drift, alarms
	tests/aws/demo.sh

go-build: ## Build all Go packages
	go build ./...

go-test: ## Go unit tests (infra tests skip themselves)
	go vet ./...
	go test ./...

test-smoke: ## Infra smoke tests against `make up` (S3 conditional PUT)
	SC_S3_ENDPOINT=$(S3_ENDPOINT) SC_S3_BUCKET=$(S3_BUCKET) go test -count=1 -v ./tests/smoke/...

e2e: e2e-replay-diff e2e-zombie e2e-budget e2e-s3-outage e2e-redis-outage \
     e2e-stuck-partition e2e-future-ts e2e-retention-gap e2e-drain ## All e2e scenarios (needs `make up`)

e2e-replay-diff: cpp-build ## replay_diff: 3 workers, failpoints and kill -9 (needs `make up`)
	tests/e2e/replay_diff.sh

e2e-zombie: cpp-build ## zombie: a frozen worker is fenced (needs `make up`)
	tests/e2e/zombie.sh

e2e-budget: cpp-build ## budget: live traffic, the ad server stops a campaign (needs `make up`)
	tests/e2e/budget.sh

e2e-s3-outage: cpp-build ## s3_outage: LocalStack frozen 60 s (needs `make up`)
	tests/e2e/s3_outage.sh

e2e-redis-outage: cpp-build ## redis_outage: Redis frozen 60 s, rebuild-spend (needs `make up`)
	tests/e2e/redis_outage.sh

e2e-stuck-partition: cpp-build ## stuck_partition: impressions p3 paused (needs `make up`)
	tests/e2e/stuck_partition.sh

e2e-future-ts: cpp-build ## future_ts: events stamped a year ahead (needs `make up`)
	tests/e2e/future_ts.sh

e2e-retention-gap: cpp-build ## retention_gap: checkpoint below the log start (needs `make up`)
	tests/e2e/retention_gap.sh

e2e-drain: cpp-build ## drain: rolling drains vs a clean run (needs `make up`)
	tests/e2e/drain.sh

purity: ## joiner/core purity grep (HANDOFF.md invariants 1-2)
	scripts/check_core_purity.sh --self-test
	scripts/check_core_purity.sh joiner/core

# ---- Protobuf -------------------------------------------------------------------
proto: proto-lint ## Lint protos and regenerate Go code
	buf generate

proto-lint: ## buf lint + format check
	buf lint
	buf format --diff --exit-code

proto-breaking: ## buf breaking against AGAINST (default: main)
	buf breaking --against '.git#branch=$(or $(AGAINST),main)'

# ---- Formatting ---------------------------------------------------------------
fmt: ## Format C++, Go and protos
	@[ -z "$(CPP_SOURCES)" ] || clang-format -i $(CPP_SOURCES)
	gofmt -w $$(git ls-files '*.go' | grep -v '^gen/')
	buf format -w

fmt-check: ## Fail if anything is unformatted
	@[ -z "$(CPP_SOURCES)" ] || clang-format --dry-run --Werror $(CPP_SOURCES)
	@out=$$(gofmt -l $$(git ls-files '*.go' | grep -v '^gen/')); [ -z "$$out" ] || { echo "gofmt needed: $$out"; exit 1; }
	buf format --diff --exit-code

clean: ## Remove build outputs
	rm -rf build
