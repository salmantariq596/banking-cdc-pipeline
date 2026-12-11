select account_key, balance_date
from {{ ref('fct_daily_balances') }}
where closing_balance <> opening_balance + total_credits - total_debits
