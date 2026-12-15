# Changelog

All notable changes are documented here. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versioning: [SemVer](https://semver.org/).

## [Unreleased]

### Fixed
- `make setup` on Windows: the virtualenv path is chosen by OS, so a fresh clone no longer calls
  `.venv/bin/python` before `.venv/Scripts` exists.
- Kafka Connect healthcheck allows 10 minutes to start: after a broker recovery it needed 8-9.
- Layer 1 reconciliation reads the CDC capture instance that covers the window, so it keeps working
  when a table has a second instance or the first one is disabled; the `reconciler` login gets
  column-level reads on whichever `CUSTOMERS` change tables exist (`make db-init`).
- `data_quality_report_age_seconds` measures the latest verdict written for any day, not the newest date.
- Kafka and Schema Registry healthchecks allow 15 and 10 minutes to start: after an unclean stop the broker
  recovers every partition first, and `make up` gave up before it finished.
- Kafka broker memory limit raised from 1536m to 2g after two OOM kills (heap is 1g, plus off-heap and the KRaft controller).

### Added
- `CUSTOMERS.risk_rating` (LOW, MEDIUM, HIGH; not PII) end to end, as the first run of the gated
  schema-change procedure (Task 25, ADR-0021): source column and second capture instance, Bronze
  and masked-topic allow lists, Silver with a date-scoped allowance for events without it, quality
  rule, staging, `dim_customer` (a new rating starts a new SCD2 version). Run `make warehouse-init`,
  then `make db-init`. An existing stack migrated after 2026-12-15 must first set its migration
  day in `MAY_BE_MISSING_THROUGH` (`silver/columns.py`).
- `make benchmark-1m`: the warehouse benchmark on a ~1M-row scratch copy, built and dropped (Task 26).
- MSK IAM policies for analysts (masked topics only) and administrators (every topic) in the
  Terraform reference (Task 8 access rules, ADR-0008 amendment).
- Alertmanager routing Prometheus alerts to Slack, and a StatsD exporter for Airflow metrics (Task 28).
- `pipeline-exporter`, recording and alert rules, Data Quality and Logs dashboards, opt-in Loki and
  Promtail (`make up-logging`), JSON logs in the Java apps (Task 28), ADR-0019 amendment.
- `make schema-drift` and its 5-minute check in `monitoring_pipeline`; gated schema-change procedure (Task 25), ADR-0021.
- End-to-end and broker-failure recovery integration tests, `make benchmark` (Task 29).
- Architecture, setup, runbook and developer docs; README status updated (Task 30, pending verification).
- Indexes on `gold.fct_transactions` (Task 26, partial), ADR-0020. Run `make dbt` to rebuild it.
- Grafana with three dashboards and Prometheus alert rules (Task 28, partial), ADR-0019. Needs
  `GRAFANA_DB_PASSWORD` and `GRAFANA_ADMIN_PASSWORD` in `.env`, then `make up`, `make warehouse-init` and
  `make up-monitoring`.
- Terraform reference for AWS (Task 27), validate-only, `make terraform-validate`, ADR-0018.
- Airflow orchestration (Tasks 21-24): daily pipeline, 5-minute monitoring, intraday reconciliation
  and batch fraud DAGs, `gold.fct_fraud_analysis`, `gold.account_risk_scores`, `make airflow`,
  ADR-0017. Needs `AIRFLOW_DB_PASSWORD` in `.env`, then `make up` and `make warehouse-init`.
- Reconciliation layers 2-4 (`make reconcile`), one audit trail for all layers and Slack or email
  alerts (Tasks 17, 18, 20), ADR-0016. Run `make setup` and `make warehouse-init`.
- Balance proof `gold.rec_balance_proof` (Task 19).
- Masked views and audited PII access (Task 16), `make test-pii`, `make test-warehouse`, ADR-0015.
  Run `make warehouse-init` before the next `make dbt`.
- Daily balance snapshot `gold.fct_daily_balances` (Task 15), ADR-0014.
- Account, date and transaction-type dimensions and `gold.fct_transactions` (Task 14), ADR-0013.
- Customer SCD2 dimension `gold.dim_customer` and the append-only `staging.stg_customer_history`
  (Task 13), ADR-0012. Run `make warehouse-init`, then `make stage` again for loaded days.
- dbt project with five staging views and their tests (Task 12), `make dbt`, ADR-0011. Needs the new
  `DW_TRANSFORMER_PASSWORD` in `.env`, then `make up` and `make warehouse-init`.
- Warehouse staging load (Task 11): Clean data merged into `staging.stg_*` with a version guard,
  `make stage`, ADR-0010. Needs the new `DW_LOADER_PASSWORD` in `.env` and `make warehouse-init`.
- Engineering playbook and master prompt for AI-assisted projects (`docs/standards/`).
- Project core instructions for AI assistants (`AGENTS.md`, `CLAUDE.md`, `.kiro/steering/`,
  `.github/copilot-instructions.md`).
- Design review of the Kiro spec and ADRs 0001-0004.
- Data quality job (Task 10): deduplicated, validated `data/clean` and `data/quarantine`, metrics,
  `make quality`, ADR-0009.
- Silver processor (Task 9): typed change events per table and day, `make silver`, `make test-spark`.
- PII-masked customer and account topics (Task 8, without Kafka ACLs), `make masking`, ADR-0008.
- Real-time fraud detection (Task 7): Kafka Streams velocity and anomaly rules, `make fraud`,
  ADR-0007.
- Layer 1 reconciliation (Task 6): source changes matched to Kafka events, `make reconcile-l1`,
  ADR-0006. Needs the new `RECON_DB_PASSWORD` in `.env`.
- Connector deploy script no longer fails with curl error 23 under Git Bash.
- Bronze landing (Task 5): Spark streaming job writing masked CDC events to partitioned Parquet,
  `make bronze`, guide `docs/guides/bronze-landing.md`.
- Debezium SQL Server connector (Task 4): config in `connectors/`, `make connector-deploy` and
  `make connector-status`, ADR-0005 (CDC event contract), guide `docs/guides/cdc-connector.md`.
  The CDC capture job scans continuously, cutting commit-to-Kafka latency from 1-5 s to p50 ~0.4 s.
- SQL Server source system: tables, constraints, stored procedures with locking and idempotency,
  CDC on all tables, least-privilege logins (Task 2).
- Python data generator and TPS simulator with an in-memory reference bank, CLI and tests (Task 3).
- CI (pre-commit, gitleaks, ruff, mypy, pytest, compose/Dockerfile/workflow lint), AI review
  gate action, CodeRabbit config, Dependabot, issue/PR templates, ruleset and label scripts.

### Fixed
- `banking-seed` groups operations into batched transactions (`--commit-every`, default 500).
  On a Docker host where each commit's log flush took ~240 ms, the full history load would
  have taken ~13 hours; measured after the change: 250,065 operations in 51 minutes, no
  rejections. Every operation still runs through the same stored procedures.
- Stored procedures re-throw immediately when called inside a caller's transaction, so a
  rejected transfer in a batch no longer commits a stray FAILED row outside the rolled-back group.
- Task 1 scaffold: Makefile without tab indentation, UTF-8 BOMs and mixed line endings, wrong
  Compose volume paths, Kafka Connect without the Avro converter, SQL Server init scripts that
  never ran, broken SQL Server healthcheck, Prometheus scraping a JMX port, hard-coded default
  passwords (see `docs/design-review.md`, section A).

### Changed
- The Claude review gate is optional (repository variable `AI_REVIEW_ENABLED`); the default
  free setup is CI + CodeRabbit + required conversation resolution.
- Kafka runs in KRaft mode (no ZooKeeper); SQL Server 2022; Confluent Platform 8.4.1; Debezium 3.7.1.
- Repository restructured into `infra/`, `sql/`, `src/`, `tests/`, `scripts/`, `docs/`.
