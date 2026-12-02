---
inclusion: always
---

# Repository structure

See section 3 of #[[file:AGENTS.md]]. Key rules:

- Infrastructure in `infra/`, SQL in `sql/<system>/`, Python in `src/banking_cdc/`, tests in
  `tests/unit` and `tests/integration`, connector configs in `connectors/`, docs in `docs/`.
- SQL scripts are numbered (`010_`, `020_`, ...) and idempotent so `make db-init` can re-run them.
- No empty placeholder folders; create a component folder when its task starts.
