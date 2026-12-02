# 0002. Money representation, sign convention and ledger invariants

- Status: Accepted
- Date: 2026-12-03
- Deciders: Salman Tariq
- Amends: design.md source schema; requirements R-1.4, R-11.6, R-12.4; properties 1, 21, 23

## Context
The design stores amounts as `DECIMAL(18,2)`, leaves the sign convention undefined, has no link from
transaction rows to their transfer or reversal, and requires "total debits equal total credits each
day", which cannot hold because deposits and withdrawals are single-sided cash movements
(design review B1-B5).

## Decision
1. All monetary columns are `DECIMAL(19,4)`; Python uses `decimal.Decimal`. Display rounding uses the
   currency's ISO 4217 minor units (USD/EUR/GBP 2, JPY 0, KWD/BHD/OMR 3) with banker's rounding.
2. `TRANSACTIONS.amount` is signed from the account's view: credit (money in) positive, debit
   (money out) negative, never zero. Each transaction row also carries `currency`.
3. A transfer produces two legs (`TRANSFER_DR` negative, `TRANSFER_CR` positive) sharing `transfer_id`.
   Transfers are same-currency only; cross-currency (FX) is out of scope.
4. A reversal is a new opposite-signed row on the same account with `reversal_of_transaction_id`.
   Each original can be reversed once; reversals cannot be reversed; reversing a transfer reverses
   both legs and sets the transfer to `REVERSED`.
5. Savings and current accounts cannot go below zero. Credit accounts can go down to `-credit_limit`.
6. Ledger invariants used by reconciliation (replacing properties 21 and 23):
   - per `transfer_id`: legs sum to zero;
   - per account and business date: `closing = opening + Σ amount`;
   - latest warehouse closing balance per account equals the source `current_balance`.

## Consequences
- Layer 4 reconciliation is now provable instead of failing by design.
- A full general ledger (journal + cash clearing account) remains a possible extension and would
  restore a bank-wide "debits = credits" check.
