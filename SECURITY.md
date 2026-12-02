# Security policy

## Reporting a vulnerability

Please do not open a public issue. Report privately through
[GitHub security advisories](https://github.com/salmantariq596/banking-cdc-pipeline/security/advisories/new).
Include the affected file or component, how to reproduce, and the impact. You will get an
acknowledgement within 5 working days.

## Scope

This is a portfolio project that uses synthetic data only. In scope: credential handling,
injection vectors, privilege escalation between the database logins, PII masking weaknesses,
and CI/CD workflow security (for example secret exposure to forks).

## Practices in this repository

- Secrets come from `.env` (gitignored) locally and from repository secrets in CI; Compose fails
  fast when a required secret is missing.
- gitleaks runs in pre-commit and CI; enable GitHub secret scanning with push protection.
- Third-party GitHub Actions are pinned to commit SHAs; workflows declare minimal permissions.
- The AI review workflow runs on `pull_request` (never `pull_request_target`), so fork PRs do not
  receive secrets, and the reviewer code is checked out from the base branch.
- Database logins are least-privilege: the application can only execute stored procedures;
  Debezium can only read source and change tables.
- PII is pseudonymized with keyed HMAC-SHA256 (ADR-0004).
