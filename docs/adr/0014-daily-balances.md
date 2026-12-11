# 0014. Daily balance snapshot

- Status: Proposed
- Date: 2026-12-11
- Amends: Task 15

## Context
The task computes each opening balance from the previous snapshot, sums debits as negative numbers
and then subtracts them. The staged history spans 2018 to 2026: a row per account and day since
opening would be about 19 million rows.

## Decisions
1. **Balances are summed from `fct_transactions`** up to the day (R-8.4), not chained from the
   previous snapshot, so a rerun gives the same result.
2. **`total_debits` is a positive amount**; `closing = opening + total_credits - total_debits`
   (design review B2, ADR-0002).
3. **Incremental, with a window.** A run replaces the last `balance_days` (90) days up to the last
   posting date and keeps older rows (R-8.5). If more days have passed since the newest stored one,
   it fills them all. `as_of_date` sets the end date for a backfill; the clock is never read. A run
   never ends before the newest stored day, so a backfill also rebuilds every day after it.
4. **Soft-deleted transactions are left out.** Every account has rows from its opening date, with
   the balance carried over quiet days.
5. **A run replaces whole days** (`unique_key = date_key`). The task's key of account and day stays
   as a unique index; using it to delete made a rerun of 1.8 million rows take 38 minutes instead
   of 3.

## Consequences
- The first build holds only the window. For more history run once with a larger window:
  `make dbt ARGS="build --vars 'balance_days: 3650'"`.
- A late transaction older than the window leaves older rows wrong. A test fails; rebuild with a
  window that reaches that day.
- `--full-refresh` drops the stored history; use a window large enough to rebuild what must be kept.
- "Daily at midnight" (R-8.1) is the orchestration task's job.
- Every run rewrites the whole window: 3 to 7 minutes for 1.8 million rows on the development
  laptop (4 CPUs). The dead rows it leaves stay until PostgreSQL's autovacuum reclaims them.
