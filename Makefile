GO ?= go
BIN_DIR := bin
COMPOSE_FILE := deployments/docker-compose.yml
ENV_FILE := $(if $(wildcard .env),.env,.env.example)
COMPOSE := docker compose --env-file $(ENV_FILE) -f $(COMPOSE_FILE)

ifneq (,$(wildcard $(ENV_FILE)))
include $(ENV_FILE)
export
endif

.DEFAULT_GOAL := help

.PHONY: help up down logs build run-api run-scheduler run-worker test fmt tidy migrate-up migrate-down demo-manual-flow demo-cron-flow demo-dag-flow

help:
	@printf "Available targets:\n"
	@printf "  up             Start local infrastructure\n"
	@printf "  down           Stop local infrastructure\n"
	@printf "  logs           Tail infrastructure logs\n"
	@printf "  build          Build all binaries into ./%s\n" "$(BIN_DIR)"
	@printf "  run-api        Run the API service\n"
	@printf "  run-scheduler  Run the scheduler service\n"
	@printf "  run-worker     Run the worker service\n"
	@printf "  test           Run all Go tests\n"
	@printf "  fmt            Format all Go files\n"
	@printf "  tidy           Tidy Go module dependencies\n"
	@printf "  migrate-up     Apply SQL migrations to local Postgres\n"
	@printf "  migrate-down   Roll back SQL migrations from local Postgres\n"
	@printf "  demo-manual-flow  Run the manual flow demo script\n"
	@printf "  demo-cron-flow    Run the cron flow demo script\n"
	@printf "  demo-dag-flow     Run the DAG flow demo script\n"
	@printf "\nNotes:\n"
	@printf "  Demo targets expect API to be available on http://localhost:8080\n"
	@printf "  Metrics: api=http://localhost:8080/metrics scheduler=http://localhost:9101/metrics worker=http://localhost:9102/metrics\n"

up:
	$(COMPOSE) up -d

down:
	$(COMPOSE) down

logs:
	$(COMPOSE) logs -f

build:
	@mkdir -p $(BIN_DIR)
	$(GO) build -o $(BIN_DIR)/api ./cmd/api
	$(GO) build -o $(BIN_DIR)/scheduler ./cmd/scheduler
	$(GO) build -o $(BIN_DIR)/worker ./cmd/worker

run-api:
	$(GO) run ./cmd/api

run-scheduler:
	$(GO) run ./cmd/scheduler

run-worker:
	$(GO) run ./cmd/worker

test:
	$(GO) test ./...

fmt:
	$(GO) fmt ./...

tidy:
	$(GO) mod tidy

migrate-up:
	sh scripts/migrate-up.sh

migrate-down:
	sh scripts/migrate-down.sh

demo-manual-flow:
	sh scripts/demo-manual-flow.sh

demo-cron-flow:
	sh scripts/demo-cron-flow.sh

demo-dag-flow:
	sh scripts/demo-dag-flow.sh
