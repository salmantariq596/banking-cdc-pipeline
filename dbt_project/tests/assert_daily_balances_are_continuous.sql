-- No missing day, and each day opens where the day before closed. A late transaction older than the
-- rebuilt window shows up in the next test; rebuild with a larger balance_days.
select account_key, balance_date
from (
    select
        account_key,
        balance_date,
        opening_balance,
        lag(balance_date) over account_days as previous_date,
        lag(closing_balance) over account_days as previous_closing
    from {{ ref('fct_daily_balances') }}
    window account_days as (partition by account_key order by balance_date)
) as days
where
    previous_date is not null
    and (balance_date <> previous_date + 1 or opening_balance <> previous_closing)
