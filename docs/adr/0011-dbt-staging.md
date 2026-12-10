# 0011. dbt staging models: own login, own container, views in gold

- Status: Proposed
- Date: 2026-12-10

## Context
Task 12 sets up dbt over the Task 11 staging tables: five views in the `gold` schema with key,
foreign-key and value tests.

## Decisions
1. **dbt runs in its own pinned image** (`infra/docker/dbt`, `make dbt`), like the Spark jobs. The
   project is mounted read-only and nothing is installed on the host.
2. **Own login, `dw_transformer`** (`DW_TRANSFORMER_PASSWORD`, `sql/warehouse/050_dbt.sql`): it
   reads the staging tables and creates objects in `gold`. It cannot change staging.
3. **Columns are listed**, not `SELECT *`. CDC bookkeeping columns stay in staging; the views keep
   `source_timestamp`, `is_deleted`, `deleted_at` and `staged_at`.
4. **Soft-deleted rows stay in the views**, so foreign keys to them still hold. Marts filter.
5. **Tests are dbt's own.** The allowed values and foreign keys repeat `quality/spec.py`; a unit
   test keeps the two in step.
6. **The folder is `dbt_project/`** (the design's name), written by hand without `dbt init` samples.

## Consequences
- `gold` now holds views with pseudonymized PII. All five are tagged `pii`, because Bronze also
  masks references, descriptions and reasons that callers can type PII into. Nothing is granted to `analyst` or `pii_reader` on them. Masked marts and grants come later.
- `dw_transformer` owns the views, so whoever holds its password can grant `SELECT` on them to
  `analyst` or `pii_reader`. Withholding those grants is a convention, not a control. The marts
  task that adds consumer access must decide who may grant it.
- To remove the login after a revert, as the warehouse admin: `ALTER ROLE dw_transformer NOLOGIN`,
  end its sessions, `DROP OWNED BY dw_transformer` (drops its views and revokes its grants; no
  staging data), then `DROP ROLE dw_transformer`.
- The foreign-key tests need every Clean day loaded; with some days missing they fail. They also
  fail when a parent row was quarantined and its children passed (ADR-0009).
- `dbt debug` reports a missing `git`, which only package downloads need. Use
  `make dbt ARGS="debug --connection"`.
- dbt's own dependencies are not locked; only `dbt-core` and `dbt-postgres` are pinned.
