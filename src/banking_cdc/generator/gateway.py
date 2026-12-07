"""The port between generator logic and a banking backend (SQL Server or in-memory)."""

from __future__ import annotations

from contextlib import AbstractContextManager
from typing import Protocol

from banking_cdc.generator.model import (
    AccountProfile,
    AccountRef,
    CustomerProfile,
    PostingResult,
    PostTransaction,
    PostTransfer,
    ReversalResult,
    ReverseTransaction,
    TransferResult,
    UpdateContact,
)


class BankingGateway(Protocol):
    """Write path into the core banking system.

    Implementations raise ``BankingError`` subclasses for business-rule rejections.
    """

    def create_customer(self, customer: CustomerProfile) -> int: ...

    def open_account(self, account: AccountProfile, customer_id: int) -> int: ...

    def post_transaction(self, op: PostTransaction) -> PostingResult: ...

    def post_transfer(self, op: PostTransfer) -> TransferResult: ...

    def reverse_transaction(self, op: ReverseTransaction) -> ReversalResult: ...

    def update_contact(self, op: UpdateContact) -> None: ...

    def list_accounts(self) -> list[AccountRef]: ...

    def list_customer_ids(self) -> list[int]: ...

    def transaction(self) -> AbstractContextManager[None]:
        """Group several calls into one all-or-nothing unit (one commit).

        Used for bulk loads, where a commit per operation is dominated by log-flush latency.
        Any error inside the block rolls the whole group back.
        """
        ...

    def close(self) -> None: ...
