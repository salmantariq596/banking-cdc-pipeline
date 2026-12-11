-- Layer 4 balance proof (R-12, ADR-0002). Every row returned is a discrepancy; none is expected.
-- A reconciliation test fails on any difference, however small (money is exact decimal).
{{ config(materialized='view', grants={'select': ['analyst', 'pii_reader']}) }}

with movements as (
    select account_key, posting_date, amount, transfer_id, currency
    from {{ ref('fct_transactions') }}
    where not is_deleted
),

-- Each snapshot next to the sum of every transaction up to its date, in one pass. The default
-- window frame includes all rows of the same day.
timeline as (
    select
        account_key,
        posting_date as day,
        amount as movement,
        currency,
        false as is_snapshot,
        cast(null as numeric(19, 4)) as closing_balance
    from movements
    union all
    select account_key, balance_date, 0, currency, true, closing_balance
    from {{ ref('fct_daily_balances') }}
),

proven as (
    select
        account_key,
        day,
        currency,
        is_snapshot,
        closing_balance,
        sum(movement) over (partition by account_key order by day) as expected_balance
    from timeline
)

select
    'balance_differs_from_transactions' as check_name,
    account_key,
    cast(null as bigint) as transfer_id,
    day as balance_date,
    currency,
    cast(expected_balance as numeric(19, 4)) as expected,
    cast(closing_balance as numeric(19, 4)) as actual
from proven
where is_snapshot and closing_balance is distinct from expected_balance

union all

-- The two legs of a transfer (and of its reversal) cancel out, per currency.
select
    'transfer_legs_do_not_cancel',
    null,
    transfer_id,
    min(posting_date),
    currency,
    0,
    cast(sum(amount) as numeric(19, 4))
from movements
where transfer_id is not null
group by transfer_id, currency
having sum(amount) <> 0
