-- Every stored day, old ones included, still equals the transactions of that day (R-8.4).
with movements as (
    select
        account_key,
        posting_date,
        sum(case when amount > 0 then amount else 0 end) as total_credits,
        sum(case when amount < 0 then -amount else 0 end) as total_debits,
        count(*) as transaction_count
    from {{ ref('fct_transactions') }}
    where not is_deleted
    group by account_key, posting_date
)

select b.account_key, b.balance_date
from {{ ref('fct_daily_balances') }} as b
left join movements as m
    on m.account_key = b.account_key and m.posting_date = b.balance_date
where
    (b.total_credits, b.total_debits, b.transaction_count)
    is distinct from
    (coalesce(m.total_credits, 0), coalesce(m.total_debits, 0), coalesce(m.transaction_count, 0))
