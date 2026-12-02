---
inclusion: always
---

# Engineering standards (project core)

Follow the project core instructions in #[[file:AGENTS.md]] on every task.

The complete engineering standard, including phases, security, data engineering, CI/CD and the
AI review policy, is #[[file:docs/standards/AI-ENGINEERING-PLAYBOOK.md]]. Read the relevant
section before design, review or CI work.

Non-negotiables, repeated here because they are the most common failures:

- Money: DECIMAL(19,4) / `Decimal`, signed amounts (credit +, debit -), currency beside every amount.
- Time: UTC everywhere; business date passed in explicitly, never `now()` in business logic.
- SQL: parameterized only, no `SELECT *` in pipeline code, no queries inside loops.
- Idempotency: every write path is replay-safe (references as idempotency keys, MERGE/upsert).
- PII: keyed HMAC masking, never in logs or fixtures.
- Verify by running before claiming done; mark tasks complete only with evidence.
- Files: UTF-8 without BOM, LF endings, Makefile recipes use tabs.
