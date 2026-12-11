-- At the last posting date the snapshot equals the source balance (ADR-0002).
select b.account_key
from {{ ref('fct_daily_balances') }} as b
inner join {{ ref('dim_account') }} as a on a.account_key = b.account_key
inner join {{ ref('stg_accounts') }} as s on s.account_id = a.account_id
where
    b.balance_date = (select max(posting_date) from {{ ref('fct_transactions') }} where not is_deleted)
    and b.closing_balance <> s.current_balance
