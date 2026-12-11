# dbt models

```bash
make up                            # existing volume only: passes the new password to PostgreSQL
make warehouse-init                # existing warehouse volume only: creates the dw_transformer login
make dbt ARGS="debug --connection"
make dbt                           # build: views, then their tests
make dbt ARGS="run --select staging"
make dbt ARGS=seed                 # before any `run` that includes the marts on a new warehouse
```

Needs `DW_TRANSFORMER_PASSWORD` in `.env` (see `.env.example`); run `make up` after adding it so the
warehouse container gets it. Load staging first with `make stage` for every Clean day, or the
foreign-key tests fail on rows whose parents are not loaded. They also fail when quality quarantined
a parent but accepted its children (ADR-0009), so check `data/quarantine` too. Decisions:
[ADR-0011](../adr/0011-dbt-staging.md).

Do not run `make stage` while `make dbt` runs: they share no lock, and a customer change loaded
mid-build can leave facts on the old customer version with every test passing. Rebuild if it happens.

Use the marts only after a build that passed: a failed build skips downstream tables and leaves
them older than the rest.

| Path | Content |
|---|---|
| `dbt_project/models/staging/stg_*.sql` | one view in `gold` per staging table (soft deletes included) and the customer history |
| `dbt_project/models/staging/schema.yml` | unique, not_null, relationships and accepted_values tests |
| `dbt_project/models/intermediate/` | customer versions (SCD2) and their unit test |
| `dbt_project/models/marts/dim_customer.sql` | the customer dimension table ([ADR-0012](../adr/0012-customer-history-scd2.md)) |
| `dbt_project/models/marts/` (others) | `dim_account`, `dim_date`, `dim_transaction_type`, `fct_transactions` ([ADR-0013](../adr/0013-star-schema.md)) |
| `dbt_project/models/marts/fct_daily_balances.sql` | balance per account and day, last 90 days per run ([ADR-0014](../adr/0014-daily-balances.md)) |
| `dbt_project/models/marts/*_masked.sql` | masked views for analysts; stored values only through logged functions ([ADR-0015](../adr/0015-pii-access.md)) |
| `dbt_project/models/reconciliation/rec_balance_proof.sql` | balance proof; every row is a discrepancy |
| `dbt_project/seeds/holidays.csv` | fixed-date holidays for `dim_date` |
| `dbt_project/tests/` | one current version, ranges, pseudonyms only, agreement with staging |

The views repeat the staging columns without CDC bookkeeping; `source_committed_at` is exposed as
`source_timestamp` and `dw_update_ts` as `staged_at`.
