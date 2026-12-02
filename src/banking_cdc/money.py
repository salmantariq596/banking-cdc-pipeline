"""Money helpers. Amounts are always ``Decimal``; never ``float`` (ADR-0002)."""

from __future__ import annotations

from decimal import ROUND_HALF_EVEN, Decimal

# ISO 4217 minor units for currencies this project uses or is likely to meet in the GCC region.
MINOR_UNITS: dict[str, int] = {
    "USD": 2,
    "EUR": 2,
    "GBP": 2,
    "AED": 2,
    "SAR": 2,
    "QAR": 2,
    "JPY": 0,
    "KWD": 3,
    "BHD": 3,
    "OMR": 3,
}

STORAGE_SCALE = Decimal("0.0001")  # DECIMAL(19,4)


def minor_units(currency: str) -> int:
    """Return the number of decimal places for ``currency``.

    Raises:
        ValueError: for an unknown or malformed currency code, so a typo cannot silently
            round money.
    """
    code = currency.upper()
    if code not in MINOR_UNITS:
        raise ValueError(f"Unsupported currency code: {currency!r}")
    return MINOR_UNITS[code]


def quantize(amount: Decimal, currency: str) -> Decimal:
    """Round ``amount`` to the currency's minor units using banker's rounding."""
    exponent = Decimal(1).scaleb(-minor_units(currency))
    return amount.quantize(exponent, rounding=ROUND_HALF_EVEN)


def to_storage(amount: Decimal) -> Decimal:
    """Round to the DECIMAL(19,4) storage scale."""
    return amount.quantize(STORAGE_SCALE, rounding=ROUND_HALF_EVEN)
