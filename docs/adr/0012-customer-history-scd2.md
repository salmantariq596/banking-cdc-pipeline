# 0012. Customer history and the SCD2 dimension

- Status: Proposed
- Date: 2026-12-10
- Amends: Task 13, R-15.2, R-15.3

## Context
Staging keeps one current row per customer, so a dimension built from it would lose every change
but the last between two loads. The task also describes an incremental model with a merge macro,
and masking SQL for clear email addresses.

## Decisions
1. **History comes from Clean.** `make stage` also adds every customer change event of the day to
   `staging.stg_customer_history`. The unique key is the event identity (customer, LSNs, serial,
   operation), so replays add nothing. The loader may only insert and read.
2. **The dimension is rebuilt from the whole history on every run** (`materialized = table`), not
   merged incrementally; there is no `scd2_merge` macro. A late or reloaded day lands in its right
   place, and about ten thousand customers rebuild in seconds.
3. **A version starts when a shown value or the deleted flag changes.** Order is the LSN order of
   ADR-0005. Of several changes at one instant the last counts. A version starts at the commit
   time; the first one of a history that begins with the create or snapshot event starts at
   `created_at` when that is earlier. Ranges are half-open: `[start, end)`.
4. **A deleted customer keeps a current version with `is_deleted = true`** (rule 9).
5. **No masking in SQL.** The values arrive as keyed pseudonyms (ADR-0004), so `email_masked`,
   `phone_masked`, `national_id_hash` and `address_masked` carry them unchanged; format-preserving
   email and phone masks are not possible from a pseudonym. A test fails on anything else.
6. **`customer_key`** is an MD5 of the identity of the event that started the version: a stable
   surrogate, not a security measure.

## Consequences
- A customer event that quality quarantined is missing from the history.
- The history load shares the limit of ADR-0010: if the lock connection is lost, a second load
  can overwrite the scratch table and commit part of a day's events, and no test sees a missing
  middle version. After the first job has stopped, run `make stage` again for both days, then
  `make dbt`.
- A history that begins with an update or delete (earlier days not loaded) starts at that event,
  and no test reports the missing part.
- Days staged before this change must be loaded again with `make stage`. A test reports a
  customer with no history or an outdated current version, not a missing older change.
- `customer_key` can change when an older day is loaded late and moves the start of a version.
  Facts that store the key (Task 14) must be rebuilt with the dimension.
- Rebuilding staging (ADR-0010) includes this table: history of Clean days that were deleted is lost.
- The pseudonym test detects clear text, it does not prevent it: it runs after the table is built,
  and `dbt run` alone skips it. The production path with clear PII (ADR-0004) is not built and
  needs its own control.
- Nothing is granted on `gold.dim_customer` to `analyst` or `pii_reader` yet.
