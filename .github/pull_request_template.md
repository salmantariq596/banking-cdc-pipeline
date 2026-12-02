## What and why

<!-- One or two sentences: what changes and the reason. Link the task and requirements. -->

Refs: T<!-- task -->, R-<!-- requirement ids -->

## How it was tested

<!-- Commands you ran and their results. "Not tested" is allowed if you say why. -->

- [ ] `make check` (lint, types, unit tests)
- [ ] Integration / manual verification:

## Risk and rollback

<!-- What could break in production, who is affected, and how to undo this change. -->

## Sensitive areas (tick every one this PR touches)

- [ ] Authentication, permissions, roles, grants, masking policies
- [ ] Money movement, balances, ledgers, transfers, reversals, rounding
- [ ] Data deletion, truncation, retention or purge
- [ ] Database schema / migration on tables with data
- [ ] Cryptography, secrets, PII handling
- [ ] CI/CD, workflows, infrastructure, deployment

> The maintainer must read every ticked area before merging. When the optional Claude gate is
> enabled, sensitive PRs also need the `ai-review:human-verified` label.

## Checklist

- [ ] One concern per PR; no unrelated refactors or formatting
- [ ] Tests cover the new behaviour and its failure paths
- [ ] Docs, ADRs, `.env.example` and the task list are updated where affected
- [ ] No secrets, real customer data or `.env` files committed
- [ ] Every AI and human review conversation is resolved (fixed or answered)
