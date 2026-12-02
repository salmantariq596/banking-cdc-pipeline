# Contributing

Thanks for helping. This project follows the standards in [AGENTS.md](AGENTS.md) and
[docs/standards/AI-ENGINEERING-PLAYBOOK.md](docs/standards/AI-ENGINEERING-PLAYBOOK.md). The short
version is below.

## Setup

```bash
cp .env.example .env      # replace every CHANGE_ME value
make setup                # .venv, dev tools, pre-commit hooks
make check                # must pass before you open a PR
```

## Workflow

1. Pick a task from [tasks.md](.kiro/specs/banking-cdc-pipeline/tasks.md) or open an issue.
2. Branch from `main`: `<type>/T<task>-<short-slug>`, for example `feat/T4-debezium-connector`.
3. Keep the PR to one concern and, ideally, under 400 changed lines.
4. Commit with [Conventional Commits](https://www.conventionalcommits.org/):
   `feat(generator): add customer contact updates` with a `Refs: T3, R-1.1` footer.
5. Open a PR using the template. Tick every sensitive area you touch.
6. Merge requires `ci-gate` and `ai-review-gate` to pass and every review conversation to be
   resolved. PRs are squash-merged.

## Rules that reviewers enforce

- Money is `Decimal` / `DECIMAL(19,4)` with a currency code; never float.
- Timestamps are timezone-aware UTC.
- SQL is parameterized; no queries inside loops; no `SELECT *` in pipeline code.
- Every write path is idempotent.
- No secrets, `.env` files, or real personal data in commits, tests or logs.
- New behaviour ships with tests; bug fixes ship with a regression test.
- Files are UTF-8 without BOM with LF line endings (pre-commit fixes this).

## AI review

The `ai-review-gate` check posts inline comments. For each comment, either fix the code and push
(the new commit is re-reviewed) or reply with your reasoning and resolve the conversation. If a
blocking finding is a false positive, a maintainer adds the `ai-review:override` label. Changes to
sensitive areas also need the maintainer's `ai-review:human-verified` label.
