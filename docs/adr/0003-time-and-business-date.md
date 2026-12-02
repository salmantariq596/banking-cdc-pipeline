# 0003. Time zone and business date

- Status: Accepted
- Date: 2026-12-03
- Deciders: Salman Tariq

## Context
The design uses `GETDATE()` (server local time) and "daily at midnight" without a time zone.
Daylight-saving shifts or a server time-zone change would move transactions between business dates
and break daily balances and reconciliation.

## Decision
- All timestamps are stored in UTC (`SYSUTCDATETIME()` in SQL Server, `timestamptz` in PostgreSQL,
  timezone-aware `datetime` in Python).
- `posting_date` is the business date, stored explicitly. For this project the business day is the UTC
  calendar day. A configurable bank timezone and end-of-day cut-off is a documented extension.
- Batch jobs and DAGs receive the logical business date as a parameter and never derive it from `now()`.

## Consequences
Deterministic re-runs and backfills. Reports for a local-time audience must convert at presentation time.
