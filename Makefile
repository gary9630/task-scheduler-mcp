SHELL := /bin/sh

PYTHON ?= python3
VENV ?= .venv
PYTHON_BIN ?= $(VENV)/bin/python
PIP ?= $(PYTHON_BIN) -m pip
DOCKER_COMPOSE ?= docker compose
NPX ?= npx

SCHEDULER_DATABASE_URL ?= postgresql://scheduler:scheduler@localhost:54329/scheduler
TEST_DATABASE_URL ?= postgresql://scheduler:scheduler@127.0.0.1:54329/scheduler_test

.DEFAULT_GOAL := help

.PHONY: help venv install db-up db-down db-logs db-psql db-init-test run smoke inspector compile test check env

help:
	@echo "Common targets:"
	@echo "  make install       Create .venv and install Python dependencies"
	@echo "  make db-up         Start PostgreSQL with docker compose"
	@echo "  make db-down       Stop docker compose services without deleting volumes"
	@echo "  make db-logs       Tail PostgreSQL logs"
	@echo "  make db-psql       Open psql inside the PostgreSQL container"
	@echo "  make db-init-test  Start DB and create scheduler_test when missing"
	@echo "  make run           Run the MCP stdio server"
	@echo "  make smoke         Start the MCP server with stdin closed for a smoke check"
	@echo "  make inspector     Launch MCP Inspector against this server"
	@echo "  make compile       Compile app and tests"
	@echo "  make test          Run PostgreSQL-backed pytest suite"
	@echo "  make check         Run compile, test, and smoke"
	@echo "  make env           Print useful local environment exports"

venv:
	@test -x "$(PYTHON_BIN)" || $(PYTHON) -m venv "$(VENV)"

install: venv
	$(PIP) install --upgrade pip
	$(PIP) install -r requirements.txt

db-up:
	$(DOCKER_COMPOSE) up -d postgres

db-down:
	$(DOCKER_COMPOSE) down

db-logs:
	$(DOCKER_COMPOSE) logs -f postgres

db-psql:
	$(DOCKER_COMPOSE) exec postgres psql -U scheduler -d scheduler

db-init-test: db-up
	$(DOCKER_COMPOSE) exec -T postgres sh -lc "psql -U scheduler -d scheduler -tc \"SELECT 1 FROM pg_database WHERE datname = 'scheduler_test'\" | grep -q 1 || createdb -U scheduler scheduler_test"

run:
	SCHEDULER_DATABASE_URL="$(SCHEDULER_DATABASE_URL)" "$(PYTHON_BIN)" -m app.mcp_server

smoke:
	SCHEDULER_DATABASE_URL="$(TEST_DATABASE_URL)" "$(PYTHON_BIN)" -m app.mcp_server < /dev/null

inspector:
	SCHEDULER_DATABASE_URL="$(TEST_DATABASE_URL)" $(NPX) @modelcontextprotocol/inspector "$(PYTHON_BIN)" -m app.mcp_server

compile:
	"$(PYTHON_BIN)" -m compileall app tests

test:
	TEST_DATABASE_URL="$(TEST_DATABASE_URL)" "$(PYTHON_BIN)" -m pytest -q

check: compile test smoke

env:
	@echo 'export SCHEDULER_DATABASE_URL=$(SCHEDULER_DATABASE_URL)'
	@echo 'export TEST_DATABASE_URL=$(TEST_DATABASE_URL)'
