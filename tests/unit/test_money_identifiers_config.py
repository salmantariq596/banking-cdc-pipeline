from __future__ import annotations

import logging
import os
from decimal import Decimal
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from banking_cdc.config import ConfigError, SqlServerSettings, load_env_file
from banking_cdc.generator import identifiers
from banking_cdc.logging_setup import JsonFormatter
from banking_cdc.money import minor_units, quantize, to_storage

# --- money ----------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("amount", "currency", "expected"),
    [
        ("10.005", "USD", "10.00"),  # banker's rounding: half to even
        ("10.015", "USD", "10.02"),
        ("1.2345", "KWD", "1.234"),  # 3-decimal GCC currency
        ("1.2355", "KWD", "1.236"),
        ("99.5", "JPY", "100"),
    ],
)
def test_quantize_uses_currency_minor_units(amount: str, currency: str, expected: str) -> None:
    assert quantize(Decimal(amount), currency) == Decimal(expected)


def test_unknown_currency_is_rejected_not_rounded() -> None:
    with pytest.raises(ValueError, match="Unsupported currency"):
        minor_units("XYZ")


def test_to_storage_rounds_to_four_places() -> None:
    assert to_storage(Decimal("1.234567")) == Decimal("1.2346")


# --- identifiers ----------------------------------------------------------------------------


@given(st.integers(min_value=0, max_value=10**15))
def test_account_numbers_are_valid_23_char_ibans(index: int) -> None:
    iban = identifiers.account_number(index)
    assert len(iban) == 23
    assert iban.startswith("AE")
    assert identifiers.is_valid_iban(iban)


def test_iban_validation_detects_a_typo() -> None:
    iban = identifiers.account_number(1234)
    tampered = iban[:-1] + ("0" if iban[-1] != "0" else "1")
    assert not identifiers.is_valid_iban(tampered)


def test_identifiers_are_unique_per_index() -> None:
    assert len({identifiers.account_number(i) for i in range(5_000)}) == 5_000
    assert len({identifiers.national_id(i, 1990) for i in range(5_000)}) == 5_000
    assert identifiers.customer_number(7) == "CUST00000007"


def test_negative_index_is_rejected() -> None:
    with pytest.raises(ValueError, match="non-negative"):
        identifiers.account_number(-1)
    with pytest.raises(ValueError, match="non-negative"):
        identifiers.customer_number(-1)


def test_reference_enforces_column_length() -> None:
    assert identifiers.reference("H", "S42", 1) == "H-S42-0000000001"
    with pytest.raises(ValueError, match="too long"):
        identifiers.reference("X" * 60, "run", 1)


# --- config ---------------------------------------------------------------------------------


def test_env_file_keeps_hash_characters_and_does_not_override(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = tmp_path / ".env"
    env.write_text(
        "# comment\nAPP_DB_PASSWORD=Abc#123\nQUOTED='x y'\nALREADY=file\nnot a pair\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("ALREADY", "process")
    monkeypatch.delenv("APP_DB_PASSWORD", raising=False)
    monkeypatch.delenv("QUOTED", raising=False)

    load_env_file(env)

    assert os.environ["APP_DB_PASSWORD"] == "Abc#123"
    assert os.environ["QUOTED"] == "x y"
    assert os.environ["ALREADY"] == "process"


def test_missing_env_file_is_ignored(tmp_path: Path) -> None:
    load_env_file(tmp_path / "missing.env")


def test_placeholder_password_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_DB_PASSWORD", "CHANGE_ME_App#2026")
    with pytest.raises(ConfigError, match="APP_DB_PASSWORD"):
        SqlServerSettings.from_env()


def test_invalid_port_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_DB_PASSWORD", "real-secret")
    monkeypatch.setenv("SQL_PORT", "14x3")
    with pytest.raises(ConfigError, match="SQL_PORT"):
        SqlServerSettings.from_env()


def test_settings_repr_never_shows_password(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("APP_DB_PASSWORD", "super-secret-value")
    monkeypatch.setenv("SQL_PORT", "1433")
    settings = SqlServerSettings.from_env()
    assert "super-secret-value" not in repr(settings)
    assert settings.port == 1433


# --- logging --------------------------------------------------------------------------------


def test_json_formatter_includes_extra_fields() -> None:
    record = logging.makeLogRecord({"msg": "hello %s", "args": ("world",), "levelname": "INFO"})
    record.count = 3
    output = JsonFormatter().format(record)
    assert '"message": "hello world"' in output
    assert '"count": 3' in output
    assert output.startswith('{"ts": "')
