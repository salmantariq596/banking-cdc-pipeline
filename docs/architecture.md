# Architecture

## Data flow

```mermaid
flowchart LR
    SRC[(SQL Server<br/>native CDC)] -->|Debezium| K{{Kafka + Schema Registry}}
    K --> BR[(Bronze<br/>raw CDC, Parquet)]
    BR -->|cdc_processor| SI[(Silver<br/>typed)]
    SI -->|data_quality| CL[(Clean)]
    SI -->|data_quality| QU[(Quarantine)]
    CL -->|load_staging| ST[(staging.stg_*)]
    ST -->|dbt| GO[(gold: dimensions, facts,<br/>daily balances, masked views)]
    K --> FR["Kafka Streams<br/>fraud rules, PII masking"]
    GO --> FB["Batch fraud (dbt)"]
    GO & ST & BR & K --> RC["Reconciliation<br/>layers 1-4"]
    RC --> AU[(reconciliation.*<br/>audit trail)]
    AF[Airflow] -.-> BR & SI & ST & GO & RC & FB
    MO["monitoring.* samples"] --> GR[Grafana]
    AU --> GR
```

| Stage | Where | What it guarantees |
|---|---|---|
| Source | `sql/source/`, stored procedures | Balances change only inside procedures that lock accounts in order; references are idempotency keys |
| Capture | Debezium to Kafka (Avro) | Every committed change, with its operation and commit time |
| Bronze | `src/banking_cdc/bronze/` | Raw events, replayable; a file sink with a commit log |
| Silver | `src/banking_cdc/silver/` | Typed rows, one version per key and offset |
| Quality | `src/banking_cdc/quality/` | Rejected rows kept in Quarantine with the rule that failed them |
| Staging | `src/banking_cdc/warehouse/` | Clean data merged with a version guard (a late event cannot overwrite a newer row) |
| Warehouse | `dbt_project/` | SCD2 customers, one fact row per transaction, a balance per account per day |
| Reconciliation | `src/banking_cdc/reconciliation/` | Counts, amounts and balances compared at four points; any difference fails |

## Decisions

Each has an ADR in [docs/adr/](adr/). The ones that shape the design:

- **Why Debezium and native CDC** (ADR-0001, 0005): changes come from the transaction log, so no
  polling, no triggers on the source, and deletes are visible.
- **Why a medallion lake** (ADR-0009, 0010): Bronze keeps the raw truth so any later layer can be
  rebuilt; Silver and Clean add structure and rules without losing the rejected rows.
- **Why not a lambda architecture:** real-time fraud rules (Kafka Streams) and batch fraud (dbt) read
  the same data but write different things; there is no duplicated business logic to keep in sync
  (ADR-0007, 0017).
- **Money** is `DECIMAL(19,4)` with a currency on every row, signed by the account's point of view
  (ADR-0002). Transfers are same-currency only.
- **PII** is masked with keyed HMAC-SHA256 and read only through logged functions (ADR-0004, 0015).
- **Reconciliation** is a first-class output with its own audit trail (ADR-0006, 0014, 0016).
- **One Airflow container** with LocalExecutor, because the design target is one machine (ADR-0017).

## Technology choices

Pinned versions are listed in [AGENTS.md](../AGENTS.md). Kafka runs in KRaft mode (no ZooKeeper).
PostgreSQL stands in for the warehouse that Redshift would be in AWS ([terraform/](../terraform/),
ADR-0018). The design review ([design-review.md](design-review.md)) lists what was changed from the
original specification and why.
