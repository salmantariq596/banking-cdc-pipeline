# 0013. Account, date and transaction models

- Status: Proposed
- Date: 2026-12-11
- Amends: Task 14

## Context
The task describes an incremental transaction fact that joins the current customer version, a date
dimension for 2020 to 2030 and account numbers masked to the last four digits.

## Decisions
1. **Facts join the customer version in force at `transaction_date`** (design review B9), not the
   current one. A change instant belongs to the new version.
2. **The fact is rebuilt in full**, not merged incrementally. `customer_key` can move when an older
   day is loaded late (ADR-0012), and a full rebuild keeps facts and dimensions consistent. The
   current volume (about 340,000 rows) rebuilds in well under the 5 minutes of R-6.5.
3. **Left joins and `not_null` tests**: a transaction without an account, customer version or date
   fails the build instead of disappearing.
4. **`account_number_masked` is the Bronze pseudonym.** The real digits do not exist downstream.
5. **`dim_date` covers 2000 to 2030**, because the staged history starts in 2018. The weekend follows the UAE
   (Friday and Saturday until 2021, then Saturday and Sunday); holidays are only 1 January and UAE National Day (`seeds/holidays.csv`).
   Islamic holidays depend on moon sighting and are not listed.
6. **`dim_transaction_type`** is added for R-6.3, with a surrogate key like the others (R-6.6).
7. **`dim_account.customer_key` is the current version** (type 1). Use the fact's key for history.

## Consequences
- Rebuild time grows with the fact table. Incremental loading needs a way to rewrite changed
  customer keys first; revisit when the build nears 5 minutes.
- After a failed `dbt build`, the skipped marts are older than the rebuilt ones, and their keys may
  not match. Use the marts only after a build that passed.
- `make stage` and `make dbt` share no lock. A load that lands between building `dim_customer` and
  the fact can put new transactions on the old customer version, and no test sees it. Run them one
  after the other; the orchestration task must enforce the order.
- `is_fraud_flagged` is always false. A rebuild would erase updates made in place, so the fraud
  tasks must feed it from their own table.
- Soft-deleted transactions are kept with `is_deleted`; sums must filter them.
- A customer history that starts partway (ADR-0012) can leave earlier transactions without a
  version, which fails the build until the missing days are loaded.
- Nothing is granted on the marts to `analyst` or `pii_reader` yet.
