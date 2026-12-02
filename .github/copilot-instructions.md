# Copilot instructions

Follow `AGENTS.md` at the repository root; it is the project core for every AI assistant.
The complete standard is `docs/standards/AI-ENGINEERING-PLAYBOOK.md`.

When reviewing pull requests, report only issues that would break in production: business-logic
errors, unhandled edge cases, data integrity (idempotency, races, unbalanced money), security
(SQL injection vectors, missing authorization, secrets or PII exposure), performance (N+1 queries,
missing indexes, unbounded queries, row-by-row writes) and unsafe migrations. Ignore style and
formatting. Call out any change that touches authentication, permissions or masking, money
movement or balances, data deletion, migrations, cryptography or CI/CD.

Domain rules: money is DECIMAL(19,4)/Decimal with a currency code; amounts are signed (credit +,
debit -); timestamps are UTC; SQL is parameterized; PII is masked with keyed HMAC.
