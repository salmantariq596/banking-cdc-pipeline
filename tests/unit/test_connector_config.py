"""Guards on the Debezium connector config: the downstream contract (ADR-0005) and no secrets."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

CONFIG_PATH = Path(__file__).parents[2] / "connectors" / "debezium-sqlserver-connector.json"
CORE_TABLES = {
    "dbo.CUSTOMERS",
    "dbo.ACCOUNTS",
    "dbo.TRANSACTIONS",
    "dbo.TRANSFERS",
    "dbo.REVERSALS",
}


@pytest.fixture(scope="module")
def config() -> dict[str, str]:
    loaded: dict[str, str] = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    return loaded


def test_all_values_are_strings_as_the_connect_rest_api_expects(config: dict[str, str]) -> None:
    assert all(isinstance(value, str) for value in config.values())


def test_password_comes_from_the_environment_not_the_file(config: dict[str, str]) -> None:
    assert config["database.password"] == "${env:DEBEZIUM_DB_PASSWORD}"


def test_captures_exactly_the_core_tables(config: dict[str, str]) -> None:
    assert set(config["table.include.list"].split(",")) == CORE_TABLES


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("topic.prefix", "banking"),  # topic names are a downstream contract
        ("decimal.handling.mode", "precise"),  # money is never a float
        ("tombstones.on.delete", "true"),
        # Off until debezium/dbz#2995 ships: on restart mid-transaction the task fails (ADR-0005).
        ("provide.transaction.metadata", "false"),
        ("errors.tolerance", "none"),  # never skip a ledger change silently
        ("topic.creation.default.retention.ms", "604800000"),  # R-3.2: 7 days
    ],
)
def test_contract_settings(config: dict[str, str], key: str, expected: str) -> None:
    assert config[key] == expected
