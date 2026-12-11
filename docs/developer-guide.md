# Developer guide

Rules for people and AI assistants are in [AGENTS.md](../AGENTS.md); the full standard is
[standards/AI-ENGINEERING-PLAYBOOK.md](standards/AI-ENGINEERING-PLAYBOOK.md).

## Environment

```bash
make setup     # .venv, package with dev extras, pre-commit hooks
make check     # ruff lint and format check, mypy --strict, unit tests with coverage (>= 80%)
```

Files are UTF-8 without BOM, LF line endings, and Makefile recipes use tabs (`.editorconfig`). On
Windows write files with an editor or the tools of your assistant, not `Out-File`.

## Tests

| Kind | Where | Run |
|---|---|---|
| Unit | `tests/unit/` | `make test` |
| Stored procedures | `tests/integration/` | `make test-integration` (needs `make up`, `make db-init`) |
| dbt models, PII grants | `tests/warehouse/` | `make test-warehouse` (throwaway PostgreSQL) |
| Spark jobs | `tests/spark/` | `make test-spark` (inside the Spark image) |
| Java | `fraud-detection-streams/` | `make fraud` builds and tests in Docker |
| Terraform | `terraform/` | `make terraform-validate` |

Use Hypothesis for invariants (money, ordering, idempotency). Test the failure path of anything that
touches money or reconciliation.

## Adding a source table

1. DDL and CDC enablement in `sql/source/`; a stored procedure if it moves money.
2. Deploy the `SAFE_COLUMNS` entry and restart Bronze before the table is enabled in Debezium:
   an unmapped table stops the whole Bronze job, not just that table. Add it to `TABLES` in the reconciliation package and to the Debezium table list, and review
   and register its columns in `src/banking_cdc/bronze/masking.py` (`SAFE_COLUMNS`); without that
   entry Bronze rejects the table's events. List only columns that cannot hold PII. Leave out
   free text and anything a caller supplies; reviewed numeric amounts, currency codes, ids and
   timestamps may be listed, because Silver needs them as typed values.
3. Silver schema and quality rules, then staging DDL in `sql/warehouse/`.
4. dbt staging view, model and tests; unit tests with fixtures that contain no real PII.
5. Run a day end to end and reconcile; update docs and the task list.

## Adding a fraud rule

Real time: a rule in `fraud-detection-streams/` with a JUnit test. Batch: a pattern in
`dbt_project/models/marts/fct_fraud_analysis.sql` with a weight, and a dbt unit test in
`marts/schema.yml`. Thresholds are dbt variables.

## Pull requests

Branch `<type>/T<task>-<slug>`, Conventional Commits with a `Refs:` footer, squash merge. Read the
template in `.github/pull_request_template.md` and tick the sensitive areas. CI (`ci-gate`) and every
review conversation must be green and resolved. Review checklist: money and PII rules from AGENTS.md,
idempotency, replay safety, no `SELECT *` in pipeline code, parameterized SQL, docs and `.env.example`
updated with the change.

## CI

`.github/workflows/ci.yml` runs hygiene (pre-commit), Python (ruff, mypy, unit tests, coverage), infra
(compose, Dockerfiles, workflows, the throwaway warehouse test), Java, secret scan and CodeQL.
`ci-gate` aggregates them.
