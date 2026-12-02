"""Synthetic customers and accounts. Deterministic for a given seed; no real personal data."""

from __future__ import annotations

import random
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import TypeVar

from faker import Faker

from banking_cdc.generator import identifiers
from banking_cdc.generator.model import AccountProfile, AccountType, CustomerProfile, UpdateContact
from banking_cdc.money import quantize

# Distributions from tasks.md, Task 3.
ACCOUNT_TYPE_WEIGHTS: Mapping[AccountType, int] = {
    AccountType.SAVINGS: 60,
    AccountType.CURRENT: 30,
    AccountType.CREDIT: 10,
}
CURRENCY_WEIGHTS: Mapping[str, int] = {"USD": 80, "EUR": 15, "GBP": 5}
CREDIT_LIMITS: Sequence[Decimal] = tuple(Decimal(v) for v in ("1000", "2500", "5000", "10000"))
MAX_ACCOUNTS_PER_CUSTOMER = 3
EMAIL_DOMAINS: Sequence[str] = ("example.com", "example.org", "example.net", "mail.example.ae")

# Mixed locales give Latin and Arabic-script names, which exercises NVARCHAR/Unicode handling.
FAKER_LOCALES: Sequence[str] = ("en_US", "en_GB", "ar_AE")

_T = TypeVar("_T")


def make_faker(seed: int) -> Faker:
    faker = Faker(list(FAKER_LOCALES))
    faker.seed_instance(seed)
    return faker


def _weighted(rng: random.Random, weights: Mapping[_T, int]) -> _T:
    return rng.choices(list(weights), weights=list(weights.values()), k=1)[0]


def _uae_mobile(rng: random.Random) -> str:
    """E.164 UAE mobile number, e.g. +971501234567 (fits VARCHAR(20))."""
    return f"+9715{rng.choice('024568')}{rng.randrange(10**7):07d}"


def _email(faker: Faker, index: int, rng: random.Random) -> str:
    local = faker["en_US"].user_name().replace(".", "_")
    return f"{local}.{index}@{rng.choice(EMAIL_DOMAINS)}"


def _locale(faker: Faker, rng: random.Random) -> Faker:
    """Pick the locale with our seeded RNG. Faker's own multi-locale choice uses the global
    ``random`` module, which would make names non-reproducible for a given seed."""
    return faker[rng.choice(FAKER_LOCALES)]


def _address(faker: Faker, rng: random.Random) -> str:
    return str(_locale(faker, rng).address()).replace("\n", ", ")[:500]


def generate_customers(
    count: int, rng: random.Random, faker: Faker, history_start: datetime
) -> list[CustomerProfile]:
    """Create ``count`` customers who all existed before ``history_start``."""
    if count <= 0:
        raise ValueError("count must be positive")
    customers: list[CustomerProfile] = []
    for index in range(1, count + 1):
        birth_date = history_start.date() - timedelta(days=rng.randint(18 * 365, 85 * 365))
        created_at = history_start - timedelta(
            days=rng.randint(400, 3000), seconds=rng.randint(0, 86_399)
        )
        customers.append(
            CustomerProfile(
                customer_number=identifiers.customer_number(index),
                full_name=str(_locale(faker, rng).name())[:200],
                email=_email(faker, index, rng),
                phone_number=_uae_mobile(rng),
                national_id=identifiers.national_id(index, birth_date.year),
                date_of_birth=birth_date,
                address=_address(faker, rng),
                created_at=created_at,
            )
        )
    return customers


def allocate_account_counts(customers: int, accounts: int, rng: random.Random) -> list[int]:
    """Give each customer 1-3 accounts so that the total equals ``accounts`` exactly."""
    if not customers <= accounts <= customers * MAX_ACCOUNTS_PER_CUSTOMER:
        raise ValueError(
            f"accounts must be between {customers} and {customers * MAX_ACCOUNTS_PER_CUSTOMER}"
        )
    counts = [1] * customers
    extra_slots = [i for i in range(customers) for _ in range(MAX_ACCOUNTS_PER_CUSTOMER - 1)]
    for i in rng.sample(extra_slots, accounts - customers):
        counts[i] += 1
    return counts


def generate_accounts(
    customers: Sequence[CustomerProfile], total: int, rng: random.Random, history_start: datetime
) -> list[AccountProfile]:
    """Open ``total`` accounts across ``customers``, all before ``history_start``."""
    counts = allocate_account_counts(len(customers), total, rng)
    accounts: list[AccountProfile] = []
    sequence = 0
    for customer, count in zip(customers, counts, strict=True):
        for _ in range(count):
            sequence += 1
            account_type = _weighted(rng, ACCOUNT_TYPE_WEIGHTS)
            currency = _weighted(rng, CURRENCY_WEIGHTS)
            window = max(1, int((history_start - customer.created_at).total_seconds()) - 86_400)
            opened_at = customer.created_at + timedelta(seconds=rng.randint(60, window))
            opened_at = opened_at.replace(microsecond=0)
            if account_type is AccountType.CREDIT:
                credit_limit, opening = rng.choice(CREDIT_LIMITS), Decimal("0")
            else:
                credit_limit = Decimal("0")
                raw = Decimal(str(round(rng.lognormvariate(7.0, 1.0), 2)))
                opening = max(Decimal("50.00"), quantize(raw, currency))
            accounts.append(
                AccountProfile(
                    account_number=identifiers.account_number(sequence),
                    customer_number=customer.customer_number,
                    account_type=account_type,
                    currency=currency,
                    credit_limit=credit_limit,
                    opening_deposit=opening,
                    opened_at=opened_at,
                )
            )
    return accounts


def random_contact_update(customer_id: int, rng: random.Random, faker: Faker) -> UpdateContact:
    """Change one contact attribute, which downstream SCD2 records as a new customer version."""
    field = rng.choice(("email", "phone_number", "address"))
    if field == "email":
        return UpdateContact(customer_id, email=_email(faker, customer_id, rng))
    if field == "phone_number":
        return UpdateContact(customer_id, phone_number=_uae_mobile(rng))
    return UpdateContact(customer_id, address=_address(faker, rng))


def history_window(end_date: date, days: int) -> tuple[date, date]:
    """Return ``[start, end)`` business dates for ``days`` of history ending before ``end_date``."""
    if days <= 0:
        raise ValueError("days must be positive")
    return end_date - timedelta(days=days), end_date
