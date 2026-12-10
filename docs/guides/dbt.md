# dbt models

```bash
make up                            # existing volume only: passes the new password to PostgreSQL
make warehouse-init                # existing warehouse volume only: creates the dw_transformer login
make dbt ARGS="debug --connection"
make dbt                           # build: views, then their tests
make dbt ARGS="run --select staging"
```

Needs `DW_TRANSFORMER_PASSWORD` in `.env` (see `.env.example`); run `make up` after adding it so the
warehouse container gets it. Load staging first with `make stage` for every Clean day, or the
foreign-key tests fail on rows whose parents are not loaded. They also fail when quality quarantined
a parent but accepted its children (ADR-0009), so check `data/quarantine` too. Decisions:
[ADR-0011](../adr/0011-dbt-staging.md).

| Path | Content |
|---|---|
| `dbt_project/models/staging/stg_*.sql` | one view in `gold` per staging table, soft deletes included |
| `dbt_project/models/staging/schema.yml` | unique, not_null, relationships and accepted_values tests |

The views repeat the staging columns without CDC bookkeeping; `source_committed_at` is exposed as
`source_timestamp` and `dw_update_ts` as `staged_at`.
