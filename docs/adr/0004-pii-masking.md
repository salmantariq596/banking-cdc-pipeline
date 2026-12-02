# 0004. PII masking: keyed HMAC and environment-dependent masking point

- Status: Accepted
- Date: 2026-12-03
- Deciders: Salman Tariq
- Amends: R-15.1, R-15.4, R-15.6, R-16, Task 8, Task 16

## Context
The design hashes PII with SHA-256 plus a fixed salt from an environment variable. Phone numbers and
national IDs have small input spaces, so an unkeyed or public-salt hash can be reversed by brute
force. R-15.4 masks PII at Bronze ingestion while R-16 needs unmasked values for privileged warehouse
users; both cannot hold in the same environment. The PostgreSQL design also relies on an
`AFTER SELECT` trigger, which does not exist.

## Decision
1. Deterministic pseudonymization uses **HMAC-SHA256** with a secret key (`PII_HMAC_KEY`, from a
   secret store; never committed). Format-preserving masks (email `j***@e***.com`, phone and account
   number keep last 4) are used for display.
2. `PIPELINE_ENV=non-prod` (default here): static masking at Bronze ingestion; raw PII never lands in
   the lake. `PIPELINE_ENV=prod`: Bronze keeps raw PII with restricted access; the warehouse masks
   dynamically by role membership (`pg_has_role(current_user, 'pii_reader', 'MEMBER')`).
3. Read access to unmasked PII is audited with `pgaudit`, or by exposing unmasked data only through a
   `SECURITY DEFINER` function that writes to `audit.pii_access_log`.

## Consequences
Masked values are stable across runs (joins still work) and cannot be reversed without the key.
Rotating the key changes every pseudonym, so rotation is a planned migration, not a routine action.
