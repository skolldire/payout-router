SHELL := /bin/bash
GO ?= go
PAYOUT_DISPATCH_REPLICAS ?= 1
MODULES := api dispatcher reconciler relay consumer fakepsp
COMPOSE := docker compose -p payout-router-local -f deploy/local/compose.yaml
START_STACK = $(COMPOSE) up -d --build --wait --wait-timeout 120
DATABASE := postgres://postgres:payout-test@127.0.0.1:55432/postgres?sslmode=disable
REDIS := 127.0.0.1:56379
export GOWORK := off
export PAYOUT_UID := $(shell id -u)
export PAYOUT_GID := $(shell id -g)

.PHONY: build lint test check-modules coverage vuln local-deps local-state local-init local-down demo integration demo-chaos rds-emulator

build:
	mkdir -p .demo/bin
	@set -e; for module in $(MODULES); do (cd "$$module" && $(GO) build -o "../.demo/bin/$$module" .); done

lint:
	test -z "$$(gofmt -l $(MODULES))"
	@set -e; for module in $(MODULES); do (cd "$$module" && $(GO) vet ./...); done
	for script in deploy/local/*.sh; do bash -n "$$script" || exit; done

test:
	GO="$(GO)" bash deploy/local/check-isolated.sh $(MODULES)

check-modules:
	@set -e; for module in $(MODULES); do (cd "$$module" && $(GO) mod tidy -diff && $(GO) mod verify); done

coverage:
	@set -eo pipefail; profile=$$(mktemp); trap 'rm -f "$$profile"' EXIT; \
	for module in api dispatcher reconciler; do \
		packages=(./internal/app); \
		if [[ "$$module" == api ]]; then packages+=(./internal/domain/...); fi; \
		(cd "$$module" && $(GO) test -coverprofile="$$profile" "$${packages[@]}"); \
		(cd "$$module" && $(GO) tool cover -func="$$profile") | \
			awk -v module="$$module" '/^total:/ {sub(/%/,"",$$3); print module, "coverage",$$3"%"; passed=($$3 + 0 >= 80)} END {exit !passed}'; \
	done

vuln:
	@set -e; for module in $(MODULES); do (cd "$$module" && govulncheck ./...); done

local-deps:
	$(COMPOSE) up -d --wait postgres redis

local-state:
	mkdir -p .demo/emulator

local-init: local-state
	$(START_STACK) --scale dispatcher=$(PAYOUT_DISPATCH_REPLICAS)

local-down:
	$(COMPOSE) down

demo: local-state
	$(COMPOSE) up --build --scale dispatcher=$(PAYOUT_DISPATCH_REPLICAS)

integration: local-init
	@set -e; source deploy/local/emulator-env.sh; \
	export PAYOUT_TEST_DATABASE="$(DATABASE)" PAYOUT_TEST_SCHEMA="$(CURDIR)/deploy/local/migrations/001.sql" \
		PAYOUT_TEST_REDIS="$(REDIS)" PAYOUT_TEST_EMULATOR="$$AWS_ENDPOINT_URL"; \
	for module in api dispatcher reconciler relay consumer; do (cd "$$module" && $(GO) test -race -count=1 ./...); done
	python3 deploy/local/e2e.py

demo-chaos: local-state
	$(START_STACK) --scale dispatcher=2
	python3 deploy/local/e2e.py --chaos

rds-emulator: local-init
	source deploy/local/emulator-env.sh && cd api && GO_ENGINE_AWS_EMULATOR_ENDPOINT="$$AWS_ENDPOINT_URL" $(GO) test -count=1 -v github.com/skolldire/go-engine/engine/providers/aws/rds -run '^TestEmulatorTokenPerPhysicalConnection$$'
