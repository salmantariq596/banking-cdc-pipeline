# Banking CDC & Reconciliation Pipeline

[![ci](https://github.com/salmantariq596/banking-cdc-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/salmantariq596/banking-cdc-pipeline/actions/workflows/ci.yml)
[![ai-review](https://github.com/salmantariq596/banking-cdc-pipeline/actions/workflows/ai-review.yml/badge.svg)](https://github.com/salmantariq596/banking-cdc-pipeline/actions/workflows/ai-review.yml)
![python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![license](https://img.shields.io/badge/license-MIT-green)

A production-style data platform for banking: it captures every change from a simulated core
banking system with **Debezium CDC**, streams it through **Kafka**, lands it in a **Bronze/Silver**
lake, models a **PostgreSQL** warehouse with **dbt** (SCD Type 2 customers, transaction facts,
daily balance snapshots), and **proves** the warehouse matches the source with four layers of
reconciliation. Fraud is flagged in real time (Kafka Streams) and in batch (Spark).

The point is not the tool list. It is the guarantees a bank needs: every change captured, every
number reconciled, money that always balances, PII protected, and every step replayable.

## Architecture

```mermaid
flowchart LR
    subgraph Source["Core banking (SQL Server 2022)"]
        SP["Stored procedures<br/>locks · idempotency · ledger rules"] --> T[(CUSTOMERS · ACCOUNTS<br/>TRANSACTIONS · TRANSFERS<br/>REVERSALS)]
        T -->|native CDC| CT[(change tables)]
    end
    GEN["Data generator<br/>+ TPS simulator"] --> SP
    CT -->|Debezium| K{{Kafka + Schema Registry<br/>Avro}}
    K --> KS["Kafka Streams<br/>real-time fraud"]
    K --> B[(Bronze<br/>raw CDC, Parquet)]
    B --> S[(Silver<br/>cleansed, deduped)]
    S --> DW[(PostgreSQL warehouse<br/>dbt star schema)]
    DW --> R["4-layer reconciliation<br/>counts · sums · balances"]
    AF["Airflow"] -.orchestrates.-> S & DW & R
    PR["Prometheus / Grafana"] -.observes.-> K & R
```

| Layer | Technology | Status |
|---|---|---|
| Source system | SQL Server 2022, stored procedures, native CDC | Done (Task 2) |
| Data generator and simulator | Python 3.12, Faker, seeded and resumable | Done (Task 3) |
| Local platform | Docker Compose, KRaft Kafka, Schema Registry, Debezium | Done (Task 1) |
| CDC connector | Debezium SQL Server connector, Avro | Done (Task 4) |
| Bronze, Silver, quality | PySpark: raw CDC, typed Silver, Clean and Quarantine | Done (Tasks 5, 9, 10) |
| Warehouse | PostgreSQL 17, dbt: SCD2 customers, facts, daily balances, masked views | Done (Tasks 11-16) |
| Reconciliation | Four layers, audit trail, Slack and email alerts | Done (Tasks 6, 17-20) |
| Fraud detection | Kafka Streams rules (real time), dbt batch patterns | Done (Tasks 7, 24) |
| Orchestration | Airflow: daily pipeline, monitoring, intraday reconciliation, batch fraud | Done (Tasks 21-23) |
| Observability | Prometheus, Grafana (3 dashboards) | Partial (Task 28) |
| Cloud reference | Terraform for AWS, validated not applied | Done as reference (Task 27) |
| Schema evolution, compaction, benchmarks | | Not built (Tasks 25, 26 partly) |

Several tasks still wait on the verification listed in the task file. Status per task, with what
was and was not verified: [.kiro/specs/banking-cdc-pipeline/tasks.md](.kiro/specs/banking-cdc-pipeline/tasks.md).
Architecture: [docs/architecture.md](docs/architecture.md).

## Quick start

Prerequisites: Docker Desktop (8 GB RAM allocated for the core stack), Python 3.12, GNU Make
(Git Bash on Windows).

```bash
cp .env.example .env          # then replace every CHANGE_ME value
make setup                    # virtualenv, dev tools, pre-commit hooks
make up                       # SQL Server, Kafka, Schema Registry, Kafka Connect, PostgreSQL
make db-init                  # schema, procedures, CDC, least-privilege logins
make seed                     # 10k customers, 20k accounts, 90 days of history
make connector-deploy         # Debezium snapshot + streaming into Kafka (docs/guides/cdc-connector.md)
make simulate TPS=100 DURATION=60
make bronze ARGS=--once       # after the connector snapshot is done; `make bronze` keeps it running
D=$(date -u +%F)              # Bronze files are dated by when Kafka received the events
make silver DATE=$D && make quality DATE=$D && make stage DATE=$D
make dbt                      # build and test the warehouse models
make reconcile LAYER=2 DATE=$D   # layer 2 reports INCOMPLETE until that UTC day has ended
```

Full guide with troubleshooting: [docs/setup-guide.md](docs/setup-guide.md). Operations:
[docs/runbook.md](docs/runbook.md). Contributing: [docs/developer-guide.md](docs/developer-guide.md).

No Docker? `banking-seed --dry-run` and `banking-simulate --dry-run` run the same logic against an
in-memory bank that enforces the same rules as the stored procedures.

| Service | Address |
|---|---|
| SQL Server | `localhost:1433` (`BankingDB`) |
| Kafka | `localhost:9092` |
| Schema Registry | http://localhost:8081 |
| Kafka Connect | http://localhost:8083 |
| PostgreSQL | `localhost:5432` (`banking_dw`) |
| Prometheus and Grafana (`make up-monitoring`) | http://localhost:9090, http://localhost:3000 |
| Airflow (`make airflow`) | http://localhost:8080 (`AIRFLOW_PORT`) |

All ports bind to `127.0.0.1` only.

## Design decisions that matter

- **Money** is `DECIMAL(19,4)` with a currency code on every row; amounts are signed (credit +,
  debit -); 3-decimal currencies (KWD, BHD, OMR) are handled. [ADR-0002](docs/adr/0002-money-and-ledger-model.md)
- **All money moves through stored procedures** that lock accounts in a fixed order (no lost
  updates, no deadlocks between opposite transfers) and treat references as idempotency keys
  (a retried request never double-posts).
- **Opening balances are real deposits**, so every balance equals the sum of its transactions;
  this is what makes balance-proof reconciliation possible.
- **Time is UTC** with an explicit business date. [ADR-0003](docs/adr/0003-time-and-business-date.md)
- **PII** is pseudonymized with keyed HMAC-SHA256, not a public salt. [ADR-0004](docs/adr/0004-pii-masking.md)
- **Least privilege**: the generator can only execute procedures; Debezium can only read.

The [design review](docs/design-review.md) lists 40+ issues found in the original spec and how each
was resolved.

## Development

```bash
make check              # ruff, mypy --strict, unit tests with coverage (>= 80%)
make test-integration   # stored-procedure tests against the running SQL Server
make help               # every command
```

Every pull request runs CI, CodeQL and a **CodeRabbit AI review** tuned to report only production
defects (logic, edge cases, data integrity, security, N+1 queries). The merge stays blocked until
CI is green and every review comment is resolved. An optional Claude-based gate can also block
merges on critical/high findings. See [docs/guides/github-and-ai-review-setup.md](docs/guides/github-and-ai-review-setup.md).

Engineering standards for humans and AI assistants: [AGENTS.md](AGENTS.md) and
[docs/standards/AI-ENGINEERING-PLAYBOOK.md](docs/standards/AI-ENGINEERING-PLAYBOOK.md).

## Repository layout

```
.github/            CI, AI review action, templates, CODEOWNERS, Dependabot
.kiro/              specs (requirements, design, tasks) and AI steering
docs/               ADRs, design review, guides, engineering standards
infra/              Docker Compose stack, custom images (Connect, Spark, dbt, Airflow), monitoring
airflow/dags/       Airflow DAGs
dbt_project/        dbt models and tests
fraud-detection-streams/  Kafka Streams fraud rules and PII masking (Java)
terraform/          AWS reference (validate-only)
sql/                SQL Server source schema and PostgreSQL warehouse bootstrap
src/banking_cdc/    Python package (generator, simulator, Spark jobs, reconciliation, monitoring)
tests/              unit, integration, warehouse and Spark tests
scripts/            database init and GitHub setup helpers
```

## License

[MIT](LICENSE). All data is synthetic.
