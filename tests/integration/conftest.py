"""Fixtures for tests that need the running stack (make up && make db-init)."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from banking_cdc.config import ConfigError, SqlServerSettings, load_env_file


@pytest.fixture(scope="module")
def settings() -> SqlServerSettings:
    load_env_file(Path(".env"))
    try:
        return SqlServerSettings.from_env()
    except ConfigError as exc:
        pytest.skip(f"SQL Server not configured: {exc}")


@pytest.fixture
def gateway(settings: SqlServerSettings) -> Iterator[object]:
    from banking_cdc.generator.sqlserver import SqlServerGateway

    try:
        gw = SqlServerGateway(settings)
    except Exception as exc:
        pytest.skip(f"SQL Server not reachable: {exc}")
    yield gw
    gw.close()
