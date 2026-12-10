# 0010. Staging holds the current state of each row, merged with a version guard

- Status: Proposed
- Date: 2026-12-09
- Deciders: Salman Tariq
- Amends: Task 11, requirements 5.1, 18.3-18.5

## Context
Task 11 asks for a Spark job that reads Silver and upserts into `staging.stg_*` with
`INSERT ... ON CONFLICT DO UPDATE`. Since Task 10 the cleansed data is in Clean, not Silver, and it
holds every change event, not one row per key. Spark's JDBC writer can only append or overwrite, it
cannot upsert. Requirement 18.5 says an event older than the stored version must be ignored.

## Decision
1. **Input is Clean** (`data/clean/<TABLE>/event_date=<DATE>`), and only for a day whose
   `dq.json` has no failed tables. The job refuses a day without metrics.
2. **Staging stores the current state:** Spark keeps the newest event per key of the day (order of
   ADR-0005: commit LSN, change LSN, event serial no; a snapshot row has no change LSN and sorts
   first). Deleted rows stay, with `is_deleted` and `deleted_at` (rule 9).
3. **Upsert in two steps.** Spark writes the day to an unlogged scratch table `staging.load_*`
   (JDBC, batch size 10,000, 6 partitions, READ_COMMITTED, `reWriteBatchedInserts`). Then one
   transaction runs `INSERT ... SELECT ... ON CONFLICT (pk) DO UPDATE ... WHERE stored_version <
   new_version` for all five tables. Replaying a day, or loading an older day later, changes nothing
   and leaves `dw_update_ts` alone.
4. **LSN columns are `TEXT COLLATE "C"`**, so comparison is byte order in every database locale.
5. **Least privilege:** the job logs in as `dw_loader`, which can write the staging tables and
   nothing else (`DW_LOADER_PASSWORD`, `sql/warehouse/040_staging.sql`).
6. **Names:** `src/banking_cdc/warehouse/load_staging.py`, not `silver_to_warehouse.py`, because
   the source is Clean.
7. **The verdict is tied to the data:** `dq.json` carries a `run_id`. The job reads it before and
   after reading Clean and stops without merging if it changed; `make quality` removes the file
   before it rewrites anything. `make quality` also holds `quality.lock` in the day's metrics
   folder, so two runs cannot mix their Clean files under one verdict.
8. **One load at a time:** the job holds a PostgreSQL advisory lock from the first scratch write to
   the merge, and a second job stops at once.

## Consequences
- The local stack connects to PostgreSQL without TLS, like every other service in it (one Docker
  network, ports bound to localhost). A deployment must require `sslmode=verify-full`.
- If the database drops the lock connection while Spark is still writing, a second job could
  start and share the scratch tables. The first job cannot merge, because its merge uses that
  connection. After it stops, run `make stage` again for both days.
- Staging has no history. The customer history (SCD2, Task 13) built from it sees one version per
  load, so several changes within one day collapse into the last one. If row-level history is
  required, Task 13 must read the event history from Clean or Task 11 needs an append-only history
  table. This needs a decision before Task 13.
- If the newest event of a key was quarantined and the day still passed the gate (under 5%
  rejected), staging keeps the older state of that key until another event arrives. The job does
  not detect this: check `rejected` in `dq.json` and the Quarantine.
- Reprocessing a day with changed cleansing rules or a new masking key does not rewrite staged rows,
  because the event versions are equal. To rebuild: stop all `make stage` runs and start no other
  until the rebuild is done (a paused load could put old rows back), check that every retained
  Clean day has a passing `dq.json`, truncate `staging.stg_*`, then run `make stage` for each of those days.
  Run no `make quality` during the rebuild either: finish any quality reruns before truncating.
  Rows whose events are only in Clean days that were deleted cannot be restored.
  These steps do not apply a new masking key: pseudonyms are made at Bronze ingest and Silver and
  Clean keep them. A key change is a separate migration (ADR-0004) that this does not cover.
- Money stays `NUMERIC(19,4)`; masked columns are text.
