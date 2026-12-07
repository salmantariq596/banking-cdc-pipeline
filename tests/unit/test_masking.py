"""PII never reaches Bronze unmasked (ADR-0004, AGENTS.md rule 8)."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from banking_cdc.bronze.masking import SAFE_COLUMNS, load_key, mask_row, pseudonym

KEY = b"k" * 32
PII = {"full_name", "email", "phone_number", "national_id", "address", "date_of_birth",
       "account_number"}  # fmt: skip
REFERENCES = {"transaction_reference", "transfer_reference", "reversal_reference"}
CALLER_TEXT = {"description", "reason"} | REFERENCES
DDL = Path(__file__).parents[2] / "sql" / "source" / "020_tables.sql"


def test_no_pii_column_is_listed_as_safe() -> None:
    assert not PII & frozenset().union(*SAFE_COLUMNS.values())


def test_every_non_pii_column_in_the_ddl_has_been_reviewed() -> None:
    columns: dict[str, set[str]] = {}
    table = ""
    for line in DDL.read_text(encoding="utf-8").splitlines():
        if match := re.search(r"CREATE TABLE dbo\.(\w+)", line):
            table = match.group(1)
        elif table and (match := re.match(r"        ([a-z_]+) +[A-Z]", line)):
            columns.setdefault(table, set()).add(match.group(1))
    assert {t: c - PII - CALLER_TEXT for t, c in columns.items()} == {
        t: set(c) for t, c in SAFE_COLUMNS.items()
    }


@given(st.text(min_size=1))
def test_pii_is_replaced_deterministically(value: str) -> None:
    row = {"customer_id": 1, "full_name": value}
    first = mask_row("CUSTOMERS", row, KEY)
    assert first == mask_row("CUSTOMERS", row, KEY)
    assert first == {"customer_id": 1, "full_name": pseudonym(value, KEY)}
    assert re.fullmatch(r"[0-9a-f]{64}", str(first["full_name"]))


def test_key_changes_the_pseudonym_and_short_keys_are_rejected() -> None:
    assert pseudonym("x", KEY) != pseudonym("x", b"j" * 32)
    with pytest.raises(ValueError, match="PII_HMAC_KEY"):
        pseudonym("x", b"short")


def test_account_number_inside_the_opening_reference_matches_the_masked_account() -> None:
    account = mask_row("ACCOUNTS", {"account_number": "AE070001"}, KEY)
    deposit = mask_row("TRANSACTIONS", {"transaction_reference": "OPEN-AE070001"}, KEY)
    assert account is not None
    assert deposit == {"transaction_reference": f"OPEN-{account['account_number']}"}


def test_unknown_columns_are_masked_and_unknown_tables_are_rejected() -> None:
    masked = mask_row("ACCOUNTS", {"iban_alias": "secret", "status": None}, KEY)
    assert masked == {"iban_alias": pseudonym("secret", KEY), "status": None}
    with pytest.raises(KeyError):
        mask_row("NEW_TABLE", {"a": 1}, KEY)


def test_missing_row_image_stays_missing() -> None:
    assert mask_row("CUSTOMERS", None, KEY) is None


@pytest.mark.parametrize("value", ["", "short", "CHANGE_ME_generate_a_64_hex_char_key"])
def test_empty_short_and_placeholder_keys_are_refused(value: str) -> None:
    with pytest.raises(ValueError, match="PII_HMAC_KEY"):
        load_key(value)
    assert load_key("a" * 64) == b"a" * 64


def test_free_text_is_masked() -> None:
    row = mask_row("TRANSFERS", {"transfer_id": 1, "description": "Rent to a person"}, KEY)
    assert row == {"transfer_id": 1, "description": pseudonym("Rent to a person", KEY)}


@pytest.mark.parametrize(
    ("table", "column"),
    [
        ("TRANSACTIONS", "transaction_reference"),
        ("TRANSFERS", "transfer_reference"),
        ("REVERSALS", "reversal_reference"),
    ],
)
def test_caller_supplied_references_are_masked(table: str, column: str) -> None:
    masked = mask_row(table, {column: "rent-for-a-person"}, KEY)
    assert masked == {column: pseudonym("rent-for-a-person", KEY)}
