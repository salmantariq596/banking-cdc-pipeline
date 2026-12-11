# 0015. Masked views and audited PII access

- Status: Proposed
- Date: 2026-12-11
- Amends: Task 16, Task 19, ADR-0004

## Context
Task 16 creates `analyst_role` and `admin_role`, masks with `CURRENT_USER = 'admin_role'` (which
never matches a member, design review B14) and grants the admin the PII table itself, which leaves
no record of who read what (R-16.6). The warehouse already has the `analyst` and `pii_reader` roles.

## Decisions
1. **Both roles read masked views**: `dim_customer_masked`, `dim_account_masked` and
   `fct_transactions_masked` (reference and description are caller-supplied text), plus the
   tables with no PII.
2. **Stored values come only from two functions**, `audit.read_customer_pii` and
   `audit.read_account_pii`. A `pii_reader` passes one id and a reason; the function logs the
   access and returns the rows. Neither role can select from the underlying tables.
3. The functions are `SECURITY DEFINER`, owned by `pii_auditor`, a role that cannot log in.
4. `pgaudit` is not in the PostgreSQL image, so the log is a table plus a server log line.
5. In `non-prod` the stored values are already keyed pseudonyms (ADR-0004).
6. **Balance proof** (`rec_balance_proof`) lists any difference, with no 0.01 tolerance: money is
   exact decimal. "Debits equal credits per day" is replaced as in ADR-0002: transfer legs cancel.

## Consequences
- A caller who rolls back removes the row from `audit.pii_access_log`; only the server log line
  remains. Use `pgaudit` or a separate audit database where that is not enough.
- Anyone who owns the warehouse (`dw_transformer`, superusers) can still read the tables.
- An existing warehouse needs `make warehouse-init` before the next `make dbt`.
