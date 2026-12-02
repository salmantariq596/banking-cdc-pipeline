---
inclusion: always
---

# Product context

Banking CDC and Reconciliation Pipeline: a portfolio project that shows production-grade data
engineering for banks and fintechs. It simulates a core banking system in SQL Server, captures
every change with Debezium into Kafka, lands it in a Bronze/Silver lake, models a PostgreSQL star
schema with dbt (SCD2 customers, transaction facts, daily balances), proves correctness with four
reconciliation layers, and detects fraud in real time and in batch.

Success means: numbers in the warehouse provably match the source (counts, amount sums, balances),
every change is traceable, PII is protected, and a reviewer can run it locally in under 30 minutes.

Specs: `.kiro/specs/banking-cdc-pipeline/`. Amendments: `docs/design-review.md`, `docs/adr/`.
