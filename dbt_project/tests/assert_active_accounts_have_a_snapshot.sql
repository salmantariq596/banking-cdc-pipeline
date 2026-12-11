-- R-8.6: every active account open by the newest snapshot date has a row for that date.
with newest as (
    select max(balance_date) as balance_date from {{ ref('fct_daily_balances') }}
)

select a.account_key
from {{ ref('dim_account') }} as a
cross join newest as n
left join {{ ref('fct_daily_balances') }} as b
    on b.account_key = a.account_key and b.balance_date = n.balance_date
where
    a.status = 'ACTIVE'
    and not a.is_deleted
    -- with no snapshot at all, every active account is uncovered
    and (n.balance_date is null or cast(a.opened_at at time zone 'UTC' as date) <= n.balance_date)
    and b.account_key is null
