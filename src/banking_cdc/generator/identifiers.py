"""Deterministic, collision-free synthetic identifiers.

Values are derived from a sequence number, so they are unique by construction and stable across
re-runs with the same seed (which makes seeding resumable through the procedures' idempotency).
"""

from __future__ import annotations

import string

_BANK_CODE = "033"  # fictional bank code inside the AE IBAN format


def customer_number(index: int) -> str:
    """``CUST00000001`` style customer number (fits VARCHAR(20))."""
    if index < 0:
        raise ValueError("index must be non-negative")
    return f"CUST{index:08d}"


def iban_check_digits(country: str, bban: str) -> str:
    """Compute ISO 13616 IBAN check digits (mod 97-10)."""
    rearranged = bban + country.upper() + "00"
    numeric = "".join(
        str(string.ascii_uppercase.index(ch) + 10) if ch.isalpha() else ch for ch in rearranged
    )
    return f"{98 - int(numeric) % 97:02d}"


def is_valid_iban(iban: str) -> bool:
    """Validate an IBAN's check digits."""
    compact = iban.replace(" ", "").upper()
    if len(compact) < 15 or not compact[:2].isalpha():
        return False
    rearranged = compact[4:] + compact[:4]
    numeric = "".join(
        str(string.ascii_uppercase.index(ch) + 10) if ch.isalpha() else ch for ch in rearranged
    )
    return numeric.isdigit() and int(numeric) % 97 == 1


def account_number(index: int) -> str:
    """UAE-format IBAN (23 chars): AE + check digits + 3-digit bank code + 16-digit account."""
    if index < 0:
        raise ValueError("index must be non-negative")
    bban = f"{_BANK_CODE}{index:016d}"
    return f"AE{iban_check_digits('AE', bban)}{bban}"


def national_id(index: int, birth_year: int) -> str:
    """Emirates-ID-shaped identifier ``784-YYYY-NNNNNNN-C`` (synthetic, unique per index)."""
    serial = f"{index:07d}"
    digits = f"784{birth_year:04d}{serial}"
    check = _luhn_check_digit(digits)
    return f"784-{birth_year:04d}-{serial}-{check}"


def _luhn_check_digit(digits: str) -> int:
    total = 0
    for position, char in enumerate(reversed(digits)):
        value = int(char)
        if position % 2 == 0:
            value *= 2
            if value > 9:
                value -= 9
        total += value
    return (10 - total % 10) % 10


def reference(prefix: str, run_id: str, sequence: int) -> str:
    """Idempotency key for a posting, e.g. ``SEED-42-0000001234`` (fits VARCHAR(64))."""
    value = f"{prefix}-{run_id}-{sequence:010d}"
    if len(value) > 64:
        raise ValueError(f"reference too long ({len(value)} > 64): {value}")
    return value
