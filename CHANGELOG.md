# Changelog

All notable changes are documented here. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versioning: [SemVer](https://semver.org/).

## [Unreleased]

### Added
- Engineering playbook and master prompt for AI-assisted projects (`docs/standards/`).
- Project core instructions for AI assistants (`AGENTS.md`, `CLAUDE.md`, `.kiro/steering/`,
  `.github/copilot-instructions.md`).
- Design review of the Kiro spec and ADRs 0001-0004.
- SQL Server source system: tables, constraints, stored procedures with locking and idempotency,
  CDC on all tables, least-privilege logins (Task 2).
- Python data generator and TPS simulator with an in-memory reference bank, CLI and tests (Task 3).
- CI (pre-commit, gitleaks, ruff, mypy, pytest, compose/Dockerfile/workflow lint), AI review
  gate action, CodeRabbit config, Dependabot, issue/PR templates, ruleset and label scripts.

### Fixed
- Task 1 scaffold: Makefile without tab indentation, UTF-8 BOMs and mixed line endings, wrong
  Compose volume paths, Kafka Connect without the Avro converter, SQL Server init scripts that
  never ran, broken SQL Server healthcheck, Prometheus scraping a JMX port, hard-coded default
  passwords (see `docs/design-review.md`, section A).

### Changed
- Kafka runs in KRaft mode (no ZooKeeper); SQL Server 2022; Confluent Platform 8.4.1; Debezium 3.7.1.
- Repository restructured into `infra/`, `sql/`, `src/`, `tests/`, `scripts/`, `docs/`.
