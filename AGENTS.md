# AGENTS.md: Project core instructions for AI assistants

This file is the single source of truth for any AI assistant working in this repository
(Claude Code reads it through `CLAUDE.md`, Kiro through `.kiro/steering/`, Copilot through
`.github/copilot-instructions.md`, Codex/Cursor/others read `AGENTS.md` directly).

The full engineering standard is [docs/standards/AI-ENGINEERING-PLAYBOOK.md](docs/standards/AI-ENGINEERING-PLAYBOOK.md).
The rules below are the project-specific subset you must follow on every task. When the
playbook and this file disagree, this file wins for this repository.

## 1. Project card

- **Name:** banking-cdc-pipeline
- **Purpose:** Portfolio-grade, production-style data platform that captures every change from a
  simulated core banking system (SQL Server) with Debezium into Kafka, lands it in a medallion
  lake (Bronze/Silver), models it in a PostgreSQL warehouse with dbt (SCD2 customers, transaction
  facts, daily balance snapshots), proves correctness with 4-layer reconciliation, and flags fraud
  in real time (Kafka Streams) and in batch (Spark).
- **Audience:** hiring managers and engineers at banks and fintechs (GCC region). The code must
  look like something a regulated bank would accept.
- **Team:** solo maintainer (Salman Tariq). Owner merges.
- **Specs:** [.kiro/specs/banking-cdc-pipeline/](.kiro/specs/banking-cdc-pipeline/) (requirements,
  design, tasks). Amendments from the design review: [docs/design-review.md](docs/design-review.md)
  and ADRs in [docs/adr/](docs/adr/).
- **Out of scope:** real customer data, cross-currency transfers (ADR-0002), a UI, real payment rails,
  production cloud deployment (Terraform is plan-only).

## 2. Stack and pinned versions

| Concern | Choice | Pin |
|---|---|---|
| Source DB | SQL Server 2022 (Developer) with native CDC + SQL Agent | `mcr.microsoft.com/mssql/server:2022-CU28-ubuntu-22.04` |
| Broker | Apache Kafka in KRaft mode (no ZooKeeper) | `confluentinc/cp-kafka:8.4.1` |
| Schemas | Confluent Schema Registry, Avro | `confluentinc/cp-schema-registry:8.4.1` |
| CDC | Debezium SQL Server connector on Confluent Connect | `cp-kafka-connect:8.4.1` + Debezium `3.7.1.Final` |
| Warehouse | PostgreSQL | `postgres:17.12` |
| Batch | PySpark (Structured Streaming and batch) | `pyspark==4.1.4` on `python:3.12.14-slim-bookworm` |
| Stream | Kafka Streams (Java 21), `fraud-detection-streams/` | Kafka `4.4.0`, Confluent serde `8.4.1`, `maven:3.9.16`, `eclipse-temurin:21.0.13.1_2-jre-noble` |
| Modelling | dbt Core + dbt-postgres, `dbt_project/` | `dbt-core==1.12.8`, `dbt-postgres==1.11.0` (`infra/docker/dbt`) |
| Orchestration | Airflow 2.10+/3.x, LocalExecutor | later task |
| Monitoring | Prometheus + kafka-exporter (+ Grafana later) | `prom/prometheus:v3.16.0`, `danielqsj/kafka-exporter:v1.11.0` |
| Python | 3.11-3.12 for the package (Spark/Airflow compatibility) | `pyproject.toml` |

Do not change a pinned version in a feature PR. Version bumps get their own PR.

## 3. Repository layout

```
.github/                  CI, AI review action, templates, CODEOWNERS, dependabot
.kiro/                    Kiro specs (requirements/design/tasks) and steering
docs/                     architecture, ADRs, design review, guides, standards (playbook + master prompt)
infra/docker/             docker-compose.yml and custom images (kafka-connect)
infra/monitoring/         Prometheus config (Grafana dashboards later)
fraud-detection-streams/  Kafka Streams fraud rules and PII masking (Java, built in Docker)
connectors/               Kafka Connect / Debezium connector configs (JSON)
sql/source/               SQL Server DDL, CDC enablement, stored procedures (ordered, idempotent)
terraform/                AWS reference (plan-only, validated not applied)
airflow/dags/             Airflow DAGs (daily pipeline, monitoring, intraday reconciliation, batch fraud)
dbt_project/              dbt models and tests over the warehouse (staging views, dimensions, transaction and balance facts)
sql/warehouse/            PostgreSQL bootstrap (schemas, roles)
src/banking_cdc/          Python package: config, generator, simulator, Spark jobs (bronze, silver, quality, warehouse), reconciliation
tests/unit/               fast tests, no containers
tests/integration/        need the docker stack (marked `integration`)
tests/warehouse/          dbt build and grant checks on a throwaway PostgreSQL
tests/spark/              Spark job tests, run in the Spark image (`make test-spark`)
scripts/                  operational helpers (db init, connector deploy, GitHub setup)
data/                     local lake storage (gitignored)
```

New components (dbt, Spark jobs, Kafka Streams, Airflow) get their own top-level folder or
sub-package when their task starts. Do not create empty placeholder folders.

## 4. Domain rules (non-negotiable)

1. **Money** is `DECIMAL(19,4)` in SQL and `decimal.Decimal` in Python. Never float. Every amount
   travels with its ISO 4217 currency code. Quantize per currency minor units when presenting.
2. **Sign convention:** `TRANSACTIONS.amount` is signed from the account's point of view:
   credit (money in) is positive, debit (money out) is negative. `amount <> 0`.
3. **Transfers** create exactly two transaction rows (debit leg, credit leg) sharing a
   `transfer_id`; the legs sum to zero. Transfers are same-currency only (ADR-0002).
4. **Reversals** create a new opposite-signed transaction linked by `reversal_of_transaction_id`,
   plus a `REVERSALS` row. A transaction can be reversed at most once; a reversal cannot be reversed.
   Reversing a transfer reverses both legs atomically.
5. **Balances** change only inside stored procedures that lock the account row (`UPDLOCK, ROWLOCK`),
   lock multiple accounts in ascending `account_id` order (deadlock avoidance), and run with
   `SET XACT_ABORT ON`. `balance_after` on each transaction equals the account balance after it.
6. **Idempotency:** `transaction_reference`/`transfer_reference` are client-supplied idempotency keys.
   Replaying a call with the same reference returns the original result and changes nothing.
7. **Time:** all timestamps are UTC (`SYSUTCDATETIME()`, `datetime.now(tz=UTC)`). `posting_date`
   is the business date (UTC calendar date for now, ADR-0003). Pipelines take the logical date as a
   parameter and never call `now()` for business logic.
8. **PII** (`full_name`, `email`, `phone_number`, `national_id`, `address`, `date_of_birth`,
   `account_number`): never logged, never in test fixtures as real data, masked with keyed
   HMAC-SHA256 (`PII_HMAC_KEY`), not a public salt (ADR-0004).
9. **Deletes** from the source propagate as soft deletes downstream (`is_deleted`, `deleted_at`).
10. **Reconciliation** compares counts, amount sums per currency, and hash totals. Any unexplained
    difference is a failure, not a warning to ignore.

## 5. Engineering rules (summary of the playbook)

- Read the relevant spec section and existing code before writing. Restate the goal and acceptance
  criteria. Ask when ambiguity changes the design; otherwise state the assumption.
- Minimum code for the acceptance criteria. No speculative abstractions or unused config.
- Surgical diffs: one concern per PR, ideally < 400 changed lines. No drive-by refactors.
- Verify by running: `make lint test` locally; integration steps when the stack is up. Never claim
  success without evidence. Never invent APIs, flags or versions.
- SQL is always parameterized. No `SELECT *` in pipeline code or models. No queries in loops (N+1).
- Python: type hints everywhere, `ruff` + `mypy --strict` clean, `pytest` with ≥80% coverage on
  `src/`, Hypothesis for invariants. Structured logging, no `print` in library code.
- Secrets only via environment variables. Compose uses `${VAR:?}` for required secrets.
  Never commit `.env`.
- Files are UTF-8 **without BOM**, LF line endings (`.gitattributes`, `.editorconfig`). On Windows,
  do not write files with PowerShell `Out-File`/`Set-Content` defaults. Makefile recipes use tabs.
- Update docs, `.env.example`, ADRs and the task list in the same PR as the change.

## 6. Git and PR workflow

- Branch: `<type>/T<task>-<slug>` (e.g. `feat/T3-data-generator`). Squash merge into `main`.
- Commits: Conventional Commits; footer `Refs: T<n>, R-<x.y>`.
- PR description follows `.github/pull_request_template.md`, including the sensitive-area checklist.
- Required to merge: `ci-gate` green and every review conversation resolved (CodeRabbit reviews
  every PR). The paid `ai-review-gate` is optional and currently off; see
  `docs/guides/github-and-ai-review-setup.md`.
- Sensitive areas (auth, permissions/masking, money movement and balances, data deletion,
  migrations, crypto, CI/CD) must be ticked in the PR template and read by the maintainer before
  merging.
- Ask before: pushing, creating or changing the GitHub repository, deleting data or branches,
  changing branch rules.

## 7. Commands

```bash
make help            # list commands
make setup           # create .venv, install package + dev tools, install pre-commit hooks
make check           # ruff lint + format check, mypy --strict, unit tests with coverage
make test            # unit tests with coverage
make test-integration  # stored-procedure tests (needs make up && make db-init)
make up              # start core stack (SQL Server, Kafka, Schema Registry, Connect, Postgres)
make db-init         # create BankingDB schema, CDC, procedures (idempotent)
make seed            # generate customers, accounts, 90 days of history
make simulate TPS=100 DURATION=60
make connector-deploy  # create/update the Debezium connector, wait until RUNNING
make connector-status
make bronze            # CDC topics to data/bronze (ARGS=--once drains and exits)
make silver DATE=YYYY-MM-DD  # Bronze to typed Silver for one day
make quality DATE=YYYY-MM-DD  # Silver to Clean + Quarantine for one day
make stage DATE=YYYY-MM-DD    # Clean to warehouse staging (PostgreSQL) for one day
make test-spark        # Spark job tests inside the Spark image
make dbt               # build and test the dbt models (ARGS=... for other dbt commands)
make test-warehouse    # dbt build and PII grant checks on a throwaway PostgreSQL
make test-pii          # grant checks on the running warehouse
make reconcile LAYER=2 DATE=YYYY-MM-DD  # layers 2-4: Kafka to Bronze, to staging, balances
make warehouse-init    # apply sql/warehouse to a running warehouse (idempotent)
make reconcile-l1 DATE=YYYY-MM-DD  # source vs Kafka, one row per table
make fraud             # build, test and start the fraud detection app
make fraud-alerts      # print fraud alerts
make terraform-validate  # fmt check and validate terraform/ (no AWS account)
make airflow           # build and start Airflow (UI port AIRFLOW_PORT, default 8080)
make masking           # start the PII-masked topic copies
make schema-drift      # published CDC columns against the pipeline's column lists
make benchmark         # warehouse query plans and timings
make benchmark-1m      # the benchmark on a ~1M-row scratch copy (built, then dropped)
make up-logging        # Loki and Promtail (opt-in, heavy on a slow disk)
make up-monitoring     # Prometheus, kafka-exporter and Grafana (http://localhost:3000)
make down / make clean
```

## 8. Task status

The authoritative task list is [.kiro/specs/banking-cdc-pipeline/tasks.md](.kiro/specs/banking-cdc-pipeline/tasks.md).
Mark a task `[x]` only after its verification steps ran successfully. If verification could not
run (for example Docker unavailable), leave it `[ ]` and add "implemented, pending verification".

## 9. Reporting

End every task with: Status · What changed (file links) · Verified (commands + results) ·
Not verified (why + exact commands) · Decisions · Risks/follow-ups · Needs input.
