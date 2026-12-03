"""``BankingGateway`` backed by the SQL Server stored procedures (sql/source/030_procedures.sql).

All writes go through procedures; the application login has no table write permissions.
Every statement is parameterized.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import pymssql

from banking_cdc.config import SqlServerSettings
from banking_cdc.generator.model import (
    AccountProfile,
    AccountRef,
    AccountType,
    BankingError,
    CustomerProfile,
    PostingResult,
    PostTransaction,
    PostTransfer,
    ReversalResult,
    ReverseTransaction,
    TransferResult,
    UpdateContact,
    error_for_code,
)

_USER_ERROR_RANGE = range(50_000, 51_000)


def _naive_utc(value: datetime | None) -> datetime | None:
    """DATETIME2 has no offset; send UTC wall-clock time."""
    if value is None:
        return None
    if value.tzinfo is not None:
        value = value.astimezone(UTC).replace(tzinfo=None)
    return value


def _translate(exc: Exception) -> Exception:
    """Turn a SQL Server THROW (50000-50999) into the matching ``BankingError``."""
    args = getattr(exc, "args", ())
    if args and isinstance(args[0], int) and args[0] in _USER_ERROR_RANGE:
        raw = args[1] if len(args) > 1 else b""
        message = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
        return error_for_code(args[0], message.split("DB-Lib error")[0].strip())
    return exc


class SqlServerGateway:
    """One connection per instance; not thread-safe (the simulator gives each worker its own)."""

    def __init__(self, settings: SqlServerSettings) -> None:
        self._conn = pymssql.connect(
            server=settings.host,
            port=str(settings.port),
            user=settings.user,
            password=settings.password,
            database=settings.database,
            autocommit=True,  # procedures own their transactions
            login_timeout=10,
            timeout=30,
        )

    @contextlib.contextmanager
    def transaction(self) -> Iterator[None]:
        """Run the block's procedure calls in one database transaction (one log flush).

        The procedures' own BEGIN/COMMIT nest inside it. A procedure error rolls the whole group
        back (SET XACT_ABORT ON), and the commit refuses to run if that already happened, so a
        rolled-back group can never be reported as committed.
        """
        self._execute_control("BEGIN TRANSACTION")
        try:
            yield
        except BaseException:
            with contextlib.suppress(pymssql.Error):  # keep the original error
                self._execute_control("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
            raise
        self._execute_control(
            "IF @@TRANCOUNT = 0 THROW 50091, 'The batch transaction was rolled back.', 1; "
            "COMMIT TRANSACTION"
        )

    def _execute_control(self, sql: str) -> None:
        with self._conn.cursor() as cursor:
            cursor.execute(sql)

    def _call(self, sql: str, params: Sequence[Any]) -> list[tuple[Any, ...]]:
        try:
            with self._conn.cursor() as cursor:
                cursor.execute(sql, tuple(params))
                rows: list[tuple[Any, ...]] = cursor.fetchall()
                return rows
        except pymssql.Error as exc:
            translated = _translate(exc)
            if isinstance(translated, BankingError):
                raise translated from exc
            raise

    def create_customer(self, customer: CustomerProfile) -> int:
        rows = self._call(
            "EXEC dbo.sp_create_customer @customer_number=%s, @full_name=%s, @email=%s, "
            "@phone_number=%s, @national_id=%s, @date_of_birth=%s, @address=%s, @created_at=%s",
            (
                customer.customer_number,
                customer.full_name,
                customer.email,
                customer.phone_number,
                customer.national_id,
                customer.date_of_birth,
                customer.address,
                _naive_utc(customer.created_at),
            ),
        )
        return int(rows[0][0])

    def open_account(self, account: AccountProfile, customer_id: int) -> int:
        rows = self._call(
            "EXEC dbo.sp_open_account @account_number=%s, @customer_id=%s, @account_type=%s, "
            "@currency=%s, @credit_limit=%s, @opening_deposit=%s, @opened_at=%s",
            (
                account.account_number,
                customer_id,
                account.account_type.value,
                account.currency,
                account.credit_limit,
                account.opening_deposit,
                _naive_utc(account.opened_at),
            ),
        )
        return int(rows[0][0])

    def post_transaction(self, op: PostTransaction) -> PostingResult:
        rows = self._call(
            "EXEC dbo.sp_process_transaction @transaction_reference=%s, @account_id=%s, "
            "@transaction_type=%s, @amount=%s, @channel=%s, @description=%s, @transaction_date=%s",
            (
                op.reference,
                op.account_id,
                op.kind.value,
                op.amount,
                op.channel.value,
                op.description,
                _naive_utc(op.at),
            ),
        )
        transaction_id, balance_after, is_replay = rows[0]
        return PostingResult(int(transaction_id), Decimal(balance_after), bool(is_replay))

    def post_transfer(self, op: PostTransfer) -> TransferResult:
        rows = self._call(
            "EXEC dbo.sp_process_transfer @transfer_reference=%s, @source_account_id=%s, "
            "@target_account_id=%s, @amount=%s, @channel=%s, @description=%s, @transfer_date=%s",
            (
                op.reference,
                op.source_account_id,
                op.target_account_id,
                op.amount,
                op.channel.value,
                op.description,
                _naive_utc(op.at),
            ),
        )
        transfer_id, status, debit_id, is_replay = rows[0]
        return TransferResult(
            int(transfer_id),
            str(status),
            None if debit_id is None else int(debit_id),
            bool(is_replay),
        )

    def reverse_transaction(self, op: ReverseTransaction) -> ReversalResult:
        rows = self._call(
            "EXEC dbo.sp_reverse_transaction @reversal_reference=%s, @original_transaction_id=%s, "
            "@reason=%s, @approved_by=%s, @reversal_date=%s",
            (
                op.reference,
                op.original_transaction_id,
                op.reason,
                op.approved_by,
                _naive_utc(op.at),
            ),
        )
        return ReversalResult(tuple(int(r[0]) for r in rows), bool(rows[0][2]) if rows else False)

    def update_contact(self, op: UpdateContact) -> None:
        self._call(
            "EXEC dbo.sp_update_customer_contact @customer_id=%s, @email=%s, "
            "@phone_number=%s, @address=%s",
            (op.customer_id, op.email, op.phone_number, op.address),
        )

    def list_accounts(self) -> list[AccountRef]:
        rows = self._call(
            "SELECT account_id, currency, account_type, credit_limit FROM dbo.ACCOUNTS "
            "WHERE status = %s",
            ("ACTIVE",),
        )
        return [AccountRef(int(r[0]), str(r[1]), AccountType(r[2]), Decimal(r[3])) for r in rows]

    def list_customer_ids(self) -> list[int]:
        return [int(r[0]) for r in self._call("SELECT customer_id FROM dbo.CUSTOMERS", ())]

    def close(self) -> None:
        self._conn.close()
