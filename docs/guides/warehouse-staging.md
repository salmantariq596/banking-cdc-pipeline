# Warehouse staging (Clean to PostgreSQL)

```bash
make quality DATE=2026-12-03   # first: Clean data and the day's quality metrics
make stage DATE=2026-12-03     # then: load it into staging.stg_*
```

Needs `DW_LOADER_PASSWORD` in `.env` (see `.env.example`). On an existing warehouse volume run
`make up` (recreates the container with the new variable) and `make warehouse-init` once, which
creates the staging tables and the `dw_loader` login. Decisions: [ADR-0010](../adr/0010-staging-current-state-merge.md).

## What it does

1. Reads `data/dq/event_date=<DATE>/dq.json` and stops if it is missing or lists failed tables.
2. Keeps the newest event of each key from `data/clean/<TABLE>/event_date=<DATE>`.
3. Writes them to `staging.load_<table>` over JDBC, then merges all five tables into
   `staging.stg_<table>` in one transaction. A row is updated only by a strictly newer event
   (commit LSN, change LSN, serial no), so reruns and late days are safe.
4. Logs the rows loaded and the rows inserted or updated per table (no values).

## Tables

`staging.stg_customers`, `stg_accounts`, `stg_transactions`, `stg_transfers`, `stg_reversals`: the
source columns, the CDC metadata (`cdc_op`, LSNs, `source_committed_at`, `is_deleted`,
`deleted_at`) and `dw_insert_ts` / `dw_update_ts`. Deleted rows stay with `is_deleted = true`.
Only the `dw_loader` login can write them; analysts have no access to staging.

## Limits

- The `stg_<table>` tables hold the current state only. The exception is customers:
  `stg_customer_history` keeps every change event for the SCD2 dimension (ADR-0012).
- Load days in date order when possible; an older day never overwrites newer data.
- Only one load runs at a time (advisory lock).
- A quarantined event leaves its row at the previous state; look at the Quarantine of that day.
