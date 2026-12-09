# 0009. Data quality keeps every distinct change and uses a small custom validator

- Status: Proposed
- Date: 2026-12-09
- Deciders: Salman Tariq
- Amends: Task 10, requirements 5.3, 5.8 and 17.4

## Context
Task 10 asks to deduplicate Silver by primary key (keeping the latest row) and to validate it with
Great Expectations. Two parts do not fit this project. Keeping only the latest row per key throws
away the history that the customer history (SCD2) and daily balance models need. Bronze masks
emails, phone numbers and dates of birth (ADR-0004), so format rules on them cannot run. Great
Expectations 1.x changed its API substantially (design review C6).

## Decision
1. **Deduplicate redeliveries, not versions.** A change event is identified by primary key, commit
   LSN, change LSN, event serial number and operation. Extra copies are dropped (the first received
   is kept) and counted. Every distinct change stays; the current state of a record is derived
   downstream by ordering on the LSNs (ADR-0005).
2. **Validation is plain Spark expressions** in `src/banking_cdc/quality/`. The rules mirror the
   source DDL (NOT NULL, CHECK) and a unit test fails when they drift apart.
3. **Masked columns are only checked for presence.** The email format and date-of-birth rules of
   the task text apply to unmasked data only and are not implemented.
4. **Rows that fail go to a Quarantine** with the names of the broken rules, and never reach Clean.
   Cleansing (trim, upper-case currency) runs first, so ` usd ` is repaired, not rejected.
5. **Dates are checked against the processed day**, never the wall clock: a timestamp must be on or
   after 2000-01-01 and before the end of the processed day (AGENTS.md rule 7).
6. **Foreign keys** are checked against every Silver day of the referenced table, before data
   quality, so a parent that was itself rejected still counts as existing.
7. **A rejection rate above 5% in any table fails the job** (R-17.6), after its outputs and
   metrics are written.

## Consequences
- A redelivery that reaches Kafka on a different UTC day is not caught here. The warehouse load
  (Task 11) must upsert on the same identity.
- Silver days must be processed in date order, or a child can be rejected for a parent that has
  not been processed yet.
- Rerunning a date replaces its Clean and Quarantine partitions.
- Rules on masked columns are limited until an unmasked production path exists.
