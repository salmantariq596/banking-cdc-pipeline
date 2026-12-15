# Banking CDC Pipeline: developer commands. Run `make help`.
# Works in Git Bash on Windows and on Linux/macOS. Recipes are tab-indented.

SHELL := bash
# Git Bash (MSYS) rewrites Unix-style paths in arguments, e.g. /scripts/db/x.sh becomes
# C:/Program Files/Git/scripts/db/x.sh, which breaks `docker compose exec`. No effect elsewhere.
export MSYS_NO_PATHCONV := 1
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

PYTHON ?= $(if $(shell command -v py 2>/dev/null),py -3.12,python3)
# by OS, not by what exists: on a fresh clone .venv is created inside `make setup` itself
VENV_BIN := $(if $(filter Windows_NT,$(OS)),.venv/Scripts,.venv/bin)
COMPOSE := docker compose --env-file .env -f infra/docker/docker-compose.yml
CONNECTOR := banking-sqlserver-connector
TPS ?= 100
DURATION ?= 60
WORKERS ?= 8

.PHONY: help setup lint format typecheck test test-integration check env-check \
        up up-monitoring down clean logs status restart-service db-init seed simulate \
        connector-deploy connector-status bronze stage dbt warehouse-init test-pii test-warehouse airflow terraform-validate reconcile reconcile-l1 \
        fraud fraud-alerts masking silver quality test-spark schema-drift benchmark benchmark-1m up-logging

help: ## List available commands
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "} {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# --- Python --------------------------------------------------------------------------------

setup: ## Create .venv, install the package with dev tools, install pre-commit hooks
	$(PYTHON) -m venv .venv
	$(VENV_BIN)/python -m pip install --quiet --upgrade pip
	$(VENV_BIN)/python -m pip install --quiet -e ".[dev]"
	$(VENV_BIN)/pre-commit install
	echo "Ready. Next: cp .env.example .env (then edit), make up, make db-init"

lint: ## Ruff lint + format check
	$(VENV_BIN)/ruff check src tests airflow .github/actions
	$(VENV_BIN)/ruff format --check src tests airflow .github/actions

format: ## Auto-format Python code
	$(VENV_BIN)/ruff format src tests airflow .github/actions
	$(VENV_BIN)/ruff check --fix src tests airflow .github/actions

typecheck: ## mypy --strict on src/
	$(VENV_BIN)/mypy

test: ## Unit tests with coverage (no containers needed)
	$(VENV_BIN)/python -m pytest -m "not integration" --cov --cov-report=term

test-integration: ## Integration tests (needs: make up && make db-init)
	$(VENV_BIN)/python -m pytest -m integration -v

check: lint typecheck test ## Everything CI runs locally

# --- Docker stack --------------------------------------------------------------------------

env-check:
	test -f .env || { echo "Missing .env. Run: cp .env.example .env and set every CHANGE_ME value."; exit 1; }
	! grep -q '=CHANGE_ME' .env || { echo ".env still contains CHANGE_ME placeholders."; exit 1; }

up: env-check ## Start core services and wait until they are healthy
	$(COMPOSE) up -d --build --wait
	$(COMPOSE) ps

up-monitoring: env-check ## Start core services plus Prometheus and kafka-exporter
	mkdir -p data/dq && { chmod 777 data/dq 2>/dev/null || true; }  # counts only, no PII; uid 1000 must write; ignore if another user owns it
	$(COMPOSE) --profile monitoring up -d --build --wait
	$(COMPOSE) --profile monitoring ps

up-logging: env-check ## Add Loki and Promtail (log search in Grafana); heavy on a slow disk
	$(COMPOSE) --profile monitoring --profile logging up -d loki promtail

down: ## Stop all services (keeps data volumes)
	$(COMPOSE) --profile monitoring --profile bronze --profile fraud --profile masking down

clean: ## Stop all services AND DELETE their data volumes (asks first)
	read -r -p "This deletes all local database and Kafka data. Type 'yes' to continue: " answer; \
		[ "$$answer" = "yes" ] && $(COMPOSE) --profile monitoring --profile bronze --profile fraud --profile masking down -v || echo "Aborted."
	[ ! -d data/bronze ] || echo "Kept data/bronze and data/checkpoints/bronze. Move both aside before the next 'make bronze'."

logs: ## Follow logs (SERVICE=name for one service)
	$(COMPOSE) logs -f $(SERVICE)

status: ## Show service status
	$(COMPOSE) --profile monitoring ps

restart-service: ## Restart one service: make restart-service SERVICE=kafka
	test -n "$(SERVICE)" || { echo "Usage: make restart-service SERVICE=<name>"; exit 1; }
	$(COMPOSE) restart $(SERVICE)

# --- Source system -------------------------------------------------------------------------

db-init: ## Create BankingDB schema, procedures, CDC and logins (idempotent)
	$(COMPOSE) exec -T sqlserver bash /scripts/db/init-source.sh

seed: ## Load 10k customers, 20k accounts, 90 days of history (override with ARGS="...")
	$(VENV_BIN)/banking-seed $(ARGS)

simulate: ## Live activity: make simulate TPS=100 DURATION=60 WORKERS=8
	$(VENV_BIN)/banking-simulate --tps $(TPS) --duration $(DURATION) --workers $(WORKERS)

# --- CDC -----------------------------------------------------------------------------------

connector-deploy: ## Create or update the Debezium SQL Server connector and wait until RUNNING
	PYTHON=$(VENV_BIN)/python bash scripts/connect/deploy-connector.sh $(CONNECTOR) \
		connectors/debezium-sqlserver-connector.json

connector-status: ## Show the Debezium connector and task status
	curl -sS http://localhost:8083/connectors/$(CONNECTOR)/status | $(VENV_BIN)/python -m json.tool

# --- Lake ------------------------------------------------------------------------------------

bronze: env-check ## Land CDC topics in data/bronze (Ctrl-C stops; ARGS=--once drains and exits)
	$(COMPOSE) --profile bronze run --rm --build bronze $(ARGS)

silver: env-check ## Bronze to Silver for one day: make silver DATE=YYYY-MM-DD
	test -n "$(DATE)" || { echo "Usage: make silver DATE=YYYY-MM-DD"; exit 1; }
	$(COMPOSE) --profile silver run --rm --build silver --date $(DATE)

quality: env-check ## Silver to Clean/Quarantine for one day: make quality DATE=YYYY-MM-DD
	test -n "$(DATE)" || { echo "Usage: make quality DATE=YYYY-MM-DD"; exit 1; }
	$(COMPOSE) --profile quality run --rm --build quality --date $(DATE)

stage: env-check ## Clean to warehouse staging for one day: make stage DATE=YYYY-MM-DD
	test -n "$(DATE)" || { echo "Usage: make stage DATE=YYYY-MM-DD"; exit 1; }
	$(COMPOSE) --profile staging run --rm --build staging --date $(DATE)

dbt: env-check ## Build and test the dbt models (ARGS=debug, "run --select staging", ...)
	$(COMPOSE) --profile dbt run --rm --build dbt $(ARGS)

test-spark: env-check ## Spark job tests, run inside the Spark image
	$(COMPOSE) --profile silver run --rm --build -v "$(CURDIR)/tests/spark:/app/tests:ro" --entrypoint python3 silver -m unittest discover -s /app/tests

# --- Warehouse and reconciliation ------------------------------------------------------------

fraud: env-check ## Build and start the real-time fraud detection app
	$(COMPOSE) --profile fraud up -d --build fraud-detection

fraud-alerts: ## Print fraud alerts from the beginning (Ctrl-C stops)
	$(COMPOSE) exec schema-registry kafka-avro-console-consumer --bootstrap-server kafka:29092 --topic banking.fraud.alerts --from-beginning --consumer-property isolation.level=read_committed --property schema.registry.url=http://localhost:8081

masking: env-check ## Build and start the PII masking stream
	@grep -E '^PII_HMAC_KEY=.{32,}' .env | grep -qv '=CHANGE_ME' || { echo "Set PII_HMAC_KEY in .env (see .env.example)."; exit 1; }
	$(COMPOSE) --profile masking up -d --build pii-masking

warehouse-init: ## Apply sql/warehouse to a running warehouse (idempotent)
	$(COMPOSE) exec -T postgres sh -c 'for f in /docker-entrypoint-initdb.d/*.sql; do psql -q -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB" -f "$$f" || exit 1; done'

test-warehouse: ## dbt build and grant checks on a throwaway PostgreSQL (needs Docker)
	bash tests/warehouse/run_throwaway.sh

schema-drift: env-check ## Compare published CDC columns with the pipeline's column lists
	$(VENV_BIN)/python -m banking_cdc.monitoring.schema_drift

benchmark: env-check ## Query plans and timings on the warehouse (tests/performance/benchmark_queries.sql)
	$(COMPOSE) exec -T postgres sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < tests/performance/benchmark_queries.sql

benchmark-1m: env-check ## The benchmark on a ~1M-row scratch copy of the fact (built, measured, dropped)
	status=0; cat tests/performance/build_1m.sql tests/performance/benchmark_queries.sql \
	  | $(COMPOSE) exec -T postgres sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' || status=$$?; \
	$(COMPOSE) exec -T postgres sh -c 'psql -q -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < tests/performance/drop_1m.sql; \
	exit $$status

test-pii: env-check ## Check role grants and PII access logging (needs a built warehouse)
	$(COMPOSE) exec -T postgres sh -c 'psql -q -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < tests/warehouse/pii_access.sql

airflow: env-check ## Start Airflow on port AIRFLOW_PORT, default 8080 (run `make warehouse-init` first)
	$(COMPOSE) --profile airflow up -d --build airflow

reconcile: ## Layers 2-4: make reconcile LAYER=2 DATE=YYYY-MM-DD
	test -n "$(LAYER)" && test -n "$(DATE)" || { echo "Usage: make reconcile LAYER=2|3|4 DATE=YYYY-MM-DD"; exit 1; }
	$(VENV_BIN)/banking-reconcile --layer $(LAYER) --date $(DATE)

reconcile-l1: ## Source vs Kafka: make reconcile-l1 DATE=YYYY-MM-DD [UNTIL=...+00:00]
	test -n "$(DATE)" || { echo "Usage: make reconcile-l1 DATE=YYYY-MM-DD"; exit 1; }
	$(VENV_BIN)/banking-reconcile-l1 --date $(DATE) $(if $(UNTIL),--until $(UNTIL))

terraform-validate: ## fmt check and validate the Terraform reference (needs Docker, no AWS account)
	docker run --rm -v "$(CURDIR)/terraform:/tf" -w /tf hashicorp/terraform:1.9 init -backend=false -input=false
	docker run --rm -v "$(CURDIR)/terraform:/tf" -w /tf hashicorp/terraform:1.9 fmt -recursive -check
	docker run --rm -v "$(CURDIR)/terraform:/tf" -w /tf hashicorp/terraform:1.9 validate
