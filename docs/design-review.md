# Design review: Banking CDC pipeline spec and Task 1 scaffold

- **Date:** 2026-12-03
- **Reviewed:** `.kiro/specs/banking-cdc-pipeline/{requirements,design,tasks}.md`, `docs/IMPLEMENTATION-PLAN.md`,
  and the Task 1 scaffold (`docker-compose.yml`, `Makefile`, `.env*`, `monitoring/`).
- **Outcome:** the spec is strong in scope and structure (EARS requirements, correctness properties,
  phased tasks). It has a few domain-logic errors that would make reconciliation fail by design, and
  the Task 1 scaffold did not run. Fixes are below; decisions are recorded as ADRs.

Severity: **Blocker** = will not work or produces wrong numbers · **Major** = wrong under realistic
conditions or a reviewer at a bank would reject it · **Minor** = improvement.

## A. Task 1 scaffold defects (all fixed in this change)

| # | Severity | Finding | Fix |
|---|---|---|---|
| A1 | Blocker | `Makefile` recipes are indented with nothing (no tab), and the file starts with a UTF-8 BOM. `make` fails with "missing separator". | Rewritten with tabs, no BOM. |
| A2 | Blocker | Compose volume paths `./source-db/schema` and `./monitoring/prometheus.yml` are resolved relative to `docker/`, so they point to non-existent paths. Docker creates an empty **directory** named `prometheus.yml`, and Prometheus fails to start. | Paths corrected relative to the compose file. |
| A3 | Blocker | `debezium/connect:2.4` does not ship the Confluent Avro converter, but the worker is configured with `AvroConverter`. Connect fails to start. The Docker Hub `debezium/*` images are also no longer published (moved to quay.io). | Custom image `infra/docker/kafka-connect/` = `cp-kafka-connect:8.4.1` (has Avro) + Debezium SQL Server `3.7.1.Final` plugin. |
| A4 | Blocker | The SQL Server image does not run `/docker-entrypoint-initdb.d` scripts (that is a Postgres convention), so the schema would never be created. | `make db-init` runs ordered, idempotent scripts with `sqlcmd` inside the container. |
| A5 | Major | SQL Server healthcheck uses `/opt/mssql-tools/bin/sqlcmd`; current images ship `/opt/mssql-tools18` (which also requires `-C`). The container never becomes healthy and every dependent service waits forever. | Healthcheck tries `mssql-tools18` first, then the legacy path. |
| A6 | Major | Prometheus scrapes `kafka:9101`, which is a JMX/RMI port, not an HTTP metrics endpoint. The target is always down. | `kafka-exporter` added (consumer lag and topic metrics in Prometheus format). |
| A7 | Major | Hard-coded default passwords in compose (`${SQL_PASSWORD:-BankingP@ssw0rd123}`) and identical values in `.env.example`. A missing `.env` silently uses a published password. | `${VAR:?}` required variables; `.env.example` holds placeholders only. |
| A8 | Major | ZooKeeper-based Kafka. ZooKeeper was removed in Kafka 4.0; Confluent 8.x is KRaft-only. | Single-node KRaft broker. |
| A9 | Minor | `version: '3.8'` key is obsolete; `prometheus:latest` is unpinned; files mix CRLF/LF and carry BOMs. | Removed / pinned / normalized via `.gitattributes` and `.editorconfig`. |
| A10 | Minor | No resource limits; SQL Server + Kafka + Connect + Postgres + later Spark and Airflow will exceed 16 GB. | `mem_limit` per service; optional services behind compose profiles. |

## B. Domain and logic issues in the spec

| # | Severity | Finding | Recommendation (adopted) |
|---|---|---|---|
| B1 | Blocker | **Property 23 / R-12.4 "total debits equal total credits for each day"** cannot hold. Deposits and withdrawals are single-sided from the bank's customer-ledger view (cash enters or leaves the bank), so daily debits never equal credits. Layer 4 would fail every day. | Restate as: (a) every transfer's legs sum to zero (`transfer_id`); (b) per account and day, `closing = opening + Σ signed amounts`; (c) per day and currency, `Σ net movement = deposits − withdrawals ± reversals`. A full general-ledger with a cash clearing account is a documented extension. ADR-0002. |
| B2 | Blocker | Sign convention is undefined. Task 15 computes `total_debits = SUM(amount) WHERE amount < 0` (negative) and then `closing = opening + credits − debits`, which **adds** debits. Every balance with a withdrawal is wrong. | Amounts are signed (credit +, debit −). `total_debits` is stored as a positive magnitude `−SUM(amount) WHERE amount < 0`. ADR-0002. |
| B3 | Blocker | `TRANSACTIONS` has no link to `TRANSFERS` or to the reversed transaction, so Property 21 ("group by transfer_reference") and Property 3 (reversal linkage) cannot be evaluated. | Add `transfer_id` (FK, nullable) and `reversal_of_transaction_id` (FK, nullable, unique). |
| B4 | Major | `DECIMAL(18,2)` with "any ISO 4217 currency" (Property 1). GCC target banks use KWD, BHD, OMR with **3** decimals; JPY has 0. Two-decimal storage loses money. | `DECIMAL(19,4)` everywhere; quantize per currency for display. |
| B5 | Major | Transfers between accounts in different currencies are possible (accounts are USD/EUR/GBP) but there is no FX rate, so legs cannot sum to zero. | Same-currency transfers only (enforced in `sp_process_transfer`). FX is out of scope (ADR-0002). |
| B6 | Major | No concurrency control described for balance updates. Two concurrent withdrawals can both pass the balance check (lost update, overdraft). | Procedures lock the account row with `UPDLOCK, ROWLOCK`, lock multiple accounts in ascending id order, and use `SET XACT_ABORT ON`. |
| B7 | Major | No idempotency on the source write path. A retried simulator call double-posts money. | `transaction_reference` / `transfer_reference` are idempotency keys; replays return the original row. |
| B8 | Major | `GETDATE()` (server local time) for timestamps; "snapshots daily at midnight" without a timezone. DST and server-timezone changes shift business dates. | `SYSUTCDATETIME()`; `posting_date` is an explicit business date (UTC for now). ADR-0003. |
| B9 | Major | Facts join `dim_customer` on `is_current = TRUE` (Task 14). A transaction from last year then shows the customer's *current* attributes, which defeats SCD2. | Point-in-time join: `transaction_date >= effective_start_date AND transaction_date < COALESCE(effective_end_date, 'infinity')`. Also make `effective_end_date` exclusive, so ranges never overlap. |
| B10 | Major | PII "deterministic hashing with a fixed salt" (Task 8). An unkeyed SHA-256 of a phone number or national ID is reversible by brute force (the input space is small). | Keyed HMAC-SHA256 with a secret key from the environment. ADR-0004. |
| B11 | Major | R-15.4 masks PII at Bronze ingestion, but R-16 needs unmasked names in the warehouse for privileged users. Both cannot be true in the same environment. | Environment mode: `non-prod` masks at Bronze (default for this project); `prod` keeps raw PII in an access-restricted Bronze and masks dynamically in the warehouse. ADR-0004. |
| B12 | Major | Design's PII audit uses `CREATE TRIGGER ... AFTER SELECT`, which does not exist in PostgreSQL. | Use `pgaudit` for read auditing, or expose unmasked data only through a `SECURITY DEFINER` function that writes the access log. |
| B13 | Major | `dim_account.account_age_days GENERATED ALWAYS AS (... CURRENT_TIMESTAMP ...) STORED` is rejected by PostgreSQL (generation expressions must be immutable). | Compute age in a view or in the query. |
| B14 | Major | Dynamic masking via `CURRENT_USER = 'admin_role'` never matches, because users log in as themselves and are *members* of the role. | `pg_has_role(current_user, 'pii_reader', 'MEMBER')`. |
| B15 | Major | Layer 1 counts SQL Server CDC change-table rows vs Kafka offsets. Updates produce two CT rows (before/after images) but one Kafka event; snapshots (`op=r`) and tombstones produce Kafka records with no CT row; offset gaps exist with transactional producers; CT rows are purged after 3 days by default. Naive counts never match. | Count CT rows with `__$operation IN (1,2,4)` per LSN-derived date; count Kafka events by consuming and filtering `op IN (c,u,d)` excluding tombstones and snapshots; set CDC retention ≥ reconciliation window. |
| B16 | Major | Fraud velocity is "> 5 per hour" in R-13.2 but "> 5 transfers per 5 minutes" in Task 7. Anomaly via "session window" cannot compute a running mean/stddev. | One rule source of truth (config); anomaly uses a per-account running aggregate (Welford) in a KTable/state store. |
| B17 | Minor | Velocity rule uses tumbling windows, which miss bursts that straddle a boundary. | Hopping or sliding windows. |
| B18 | Minor | Terraform "dev < $500/month" with RDS SQL Server Multi-AZ, 3-broker MSK, EMR, Redshift and MWAA is unrealistic (roughly $2.5-4k/month). | Keep plan-only; document a cost table; use smaller dev sizes or Aurora PostgreSQL as source in cloud. |
| B19 | Minor | Airflow with CeleryExecutor + Redis on a laptop competes with Spark and SQL Server for RAM. | LocalExecutor; Celery documented as the scale-out option. |
| B21 | Blocker | Task 3 seeds accounts with "random opening balances" written directly to `current_balance`. The balance then no longer equals the sum of its transactions, so Layer 4 balance proof fails for every account. | The opening balance is posted as a real `DEPOSIT` transaction by `sp_open_account`. |
| B22 | Major | Concurrency: a procedure that takes `SYSUTCDATETIME()` before acquiring the account lock can commit after a later-timestamped posting, so `balance_after` order and event-time order disagree. | Procedures read the clock only after the row locks are held (found and fixed during implementation). |
| B20 | Minor | GDPR-style erasure vs 7-year retention is not addressed. Immutable Bronze conflicts with "right to be forgotten". | Crypto-shredding (per-customer key) noted as a design option; out of scope for the portfolio, documented in the security doc. |

## C. Missing pieces worth adding

| # | Area | What to add |
|---|---|---|
| C1 | Source | `ACCOUNTS.credit_limit` so CREDIT accounts can go negative up to a limit; savings/current cannot. |
| C2 | Source | A `sp_update_customer_contact` procedure so the simulator produces customer updates (SCD2 needs changes to track). |
| C3 | CDC | Debezium heartbeat (`heartbeat.interval.ms`) so offsets advance during idle periods; signal table for ad-hoc incremental snapshots; dead-letter topic for converter errors. |
| C4 | Kafka | Explicit topic creation with partitions keyed by `account_id`, `retention.ms` ≥ 7 days, `min.insync.replicas` documented for prod, `cleanup.policy` choice per topic. |
| C5 | Lake | Use Delta Lake or Apache Iceberg for Silver instead of plain Parquet. MERGE, idempotent upserts, time travel and schema evolution become built-in rather than hand-written. |
| C6 | Quality | Great Expectations 1.x changed its API substantially; pin the version or use dbt tests + a small custom validator for Spark. |
| C7 | Lineage | OpenLineage (Airflow + Spark + dbt integrations) with Marquez, so impact analysis is demonstrable. |
| C8 | Ops | Backfill and replay runbook (reset connector offsets, re-snapshot a table, reprocess a Bronze date range). |
| C9 | Ops | Data retention jobs and CDC cleanup job settings (`sys.sp_cdc_change_job @retention`). |
| C10 | Testing | Testcontainers-based integration tests; property-based tests for the ledger invariants (Hypothesis). |
| C11 | Delivery | CI, AI review gate, CodeRabbit, branch ruleset, pre-commit, dependabot (added in this change). |
| C12 | Docs | ADRs (added), threat model, cost table, and a demo script for interviews. |

## D. Updated correctness properties (replace 21 and 23)

- **P21 (Transfer balance):** for every `transfer_id`, the two transaction legs have the same
  currency and `SUM(amount) = 0`.
- **P23 (Account balance identity):** for every account and business date,
  `closing_balance = opening_balance + SUM(amount)` over that date's transactions, and the latest
  `closing_balance` equals `ACCOUNTS.current_balance` in the source.
- **P36 (Reversal integrity):** a reversal has `amount = −original.amount`, the same account and
  currency, and each original is reversed at most once.
- **P37 (Idempotent posting):** posting the same reference twice yields one transaction and one
  balance change.
