SHELL := /bin/bash
.DEFAULT_GOAL := help

GO          ?= go
DOCKER      ?= docker
COMPOSE     := $(DOCKER) compose -f deploy/docker-compose.yml
PROJECT     := hoopmatch

DB_AUTH         ?= postgres://hoopmatch:hoopmatch@localhost:5432/hoopmatch_auth?sslmode=disable
DB_MATCH        ?= postgres://hoopmatch:hoopmatch@localhost:5432/hoopmatch_match?sslmode=disable
DB_RATING       ?= postgres://hoopmatch:hoopmatch@localhost:5432/hoopmatch_rating?sslmode=disable
DB_NOTIFICATION ?= postgres://hoopmatch:hoopmatch@localhost:5432/hoopmatch_notification?sslmode=disable

KAFKA_BROKERS ?= localhost:9092
REDIS_ADDR    ?= localhost:6379
JWT_SECRET    ?= dev-secret-change-me

AUTH_PORT  ?= 50051
MATCH_PORT ?= 50052
RATING_PORT?= 50053
NOTIF_PORT ?= 50054

COMMON_ENV := \
	ENV=dev \
	JWT_SECRET="$(JWT_SECRET)" \
	KAFKA_BROKERS="$(KAFKA_BROKERS)" \
	REDIS_ADDR="$(REDIS_ADDR)"

.PHONY: help
help:
	@grep -E '^[a-zA-Z0-9_-]+:.*?##' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?##"}{printf "  %-22s %s\n", $$1, $$2}'

##@ Code

.PHONY: tidy
tidy: ## go mod tidy
	$(GO) mod tidy

.PHONY: proto
proto: ## generate Go code from proto
	buf generate

.PHONY: proto-lint
proto-lint: ## lint proto files
	buf lint

.PHONY: build
build: ## go build ./...
	$(GO) build ./...

.PHONY: lint
lint: ## golangci-lint
	golangci-lint run ./...

TEST_PKGS := ./internal/... ./pkg/... ./cmd/hoopctl/internal/...

# Coverage is measured against business-logic packages only. The app composition
# (cmd/, internal/<svc>/app.go, repositories) is verified via integration tests
# and the e2e smoke script.
COVER_PKGS_LIST := \
	./internal/auth/service \
	./internal/auth/transport \
	./internal/match/service \
	./internal/match/transport \
	./internal/match/livehub \
	./internal/match/kafka \
	./internal/rating/service \
	./internal/rating/transport \
	./internal/rating/elo \
	./internal/rating/kafka \
	./internal/notification/service \
	./internal/notification/transport \
	./internal/notification/hub \
	./internal/notification/kafka \
	./pkg/auth \
	./pkg/config \
	./pkg/grpcx/errs \
	./pkg/grpcx/interceptors \
	./pkg/kafka \
	./pkg/logger \
	./pkg/observability \
	./pkg/postgres \
	./pkg/redis
COVER_PKGS := $(shell echo $(COVER_PKGS_LIST) | tr ' ' ',')

.PHONY: test
test: ## unit tests with race + coverage (>=80% on business logic)
	$(GO) test $(TEST_PKGS) -race -short \
		-coverprofile=coverage.out -covermode=atomic \
		-coverpkg=$(COVER_PKGS)
	@$(GO) tool cover -func=coverage.out | tail -1

.PHONY: test-integration
test-integration: ## integration tests (requires Docker)
	INTEGRATION=1 $(GO) test ./... -race -tags=integration -timeout=10m

.PHONY: coverage-html
coverage-html: test ## open coverage report in browser
	$(GO) tool cover -html=coverage.out -o coverage.html
	open coverage.html

.PHONY: mocks
mocks: ## regenerate mocks
	$(GO) generate ./...

##@ Local infrastructure

.PHONY: infra-up
infra-up: ## docker compose up
	$(COMPOSE) up -d postgres kafka redis

.PHONY: infra-stack-up
infra-stack-up: ## docker compose up with all services
	$(COMPOSE) up -d

.PHONY: infra-down
infra-down: ## stop and remove containers
	$(COMPOSE) down

.PHONY: infra-clean
infra-clean: ## stop and remove containers AND volumes
	$(COMPOSE) down -v

.PHONY: infra-logs
infra-logs: ## tail container logs
	$(COMPOSE) logs -f --tail=100

##@ Migrations

.PHONY: migrate-up
migrate-up: ## apply migrations for all services
	goose -dir internal/auth/migrations         postgres "$(DB_AUTH)"         up
	goose -dir internal/match/migrations        postgres "$(DB_MATCH)"        up
	goose -dir internal/rating/migrations       postgres "$(DB_RATING)"       up
	goose -dir internal/notification/migrations postgres "$(DB_NOTIFICATION)" up

.PHONY: migrate-down
migrate-down: ## rollback last migration for all services
	goose -dir internal/auth/migrations         postgres "$(DB_AUTH)"         down
	goose -dir internal/match/migrations        postgres "$(DB_MATCH)"        down
	goose -dir internal/rating/migrations       postgres "$(DB_RATING)"       down
	goose -dir internal/notification/migrations postgres "$(DB_NOTIFICATION)" down

##@ Run services locally (go run)

.PHONY: run-auth
run-auth: ## run auth service
	$(COMMON_ENV) DB_URL="$(DB_AUTH)" GRPC_PORT=$(AUTH_PORT) METRICS_PORT=9091 \
		$(GO) run ./cmd/auth

.PHONY: run-match
run-match: ## run match service
	$(COMMON_ENV) DB_URL="$(DB_MATCH)" GRPC_PORT=$(MATCH_PORT) METRICS_PORT=9092 \
	RATING_ADDR="localhost:$(RATING_PORT)" \
		$(GO) run ./cmd/match

.PHONY: run-rating
run-rating: ## run rating service
	$(COMMON_ENV) DB_URL="$(DB_RATING)" GRPC_PORT=$(RATING_PORT) METRICS_PORT=9093 \
		$(GO) run ./cmd/rating

.PHONY: run-notif
run-notif: ## run notification service
	$(COMMON_ENV) DB_URL="$(DB_NOTIFICATION)" GRPC_PORT=$(NOTIF_PORT) METRICS_PORT=9094 \
		$(GO) run ./cmd/notification

##@ CLI

.PHONY: cli
cli: ## hoopctl (use ARGS="...")
	$(GO) run ./cmd/hoopctl $(ARGS)

##@ Kubernetes (kind)

KIND_CLUSTER ?= hoopmatch

.PHONY: kind-up
kind-up: ## create kind cluster
	kind get clusters | grep -q $(KIND_CLUSTER) || kind create cluster --name $(KIND_CLUSTER)

.PHONY: kind-down
kind-down: ## delete kind cluster
	kind delete cluster --name $(KIND_CLUSTER)

.PHONY: docker-build
docker-build: ## build all service docker images
	@for svc in auth match rating notification; do \
	  $(DOCKER) build -f deploy/docker/Dockerfile --build-arg SERVICE=$$svc -t hoopmatch-$$svc:dev . ; \
	done

.PHONY: kind-load
kind-load: docker-build ## load images into kind
	@for svc in auth match rating notification; do \
	  kind load docker-image hoopmatch-$$svc:dev --name $(KIND_CLUSTER) ; \
	done

.PHONY: k8s-up
k8s-up: kind-up kind-load ## deploy stack to kind
	kubectl apply -k deploy/k8s/overlays/dev

.PHONY: k8s-down
k8s-down: ## remove stack from kind
	kubectl delete -k deploy/k8s/overlays/dev --ignore-not-found

.PHONY: k8s-status
k8s-status: ## show pods/services
	kubectl -n hoopmatch get pods,svc

##@ E2E

.PHONY: e2e
e2e: ## run smoke e2e against running compose stack
	bash scripts/e2e-smoke.sh
