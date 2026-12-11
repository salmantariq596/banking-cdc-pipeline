-- One row per account per day (R-8). Each run rebuilds the last `balance_days` days up to the
-- last posting date (or `as_of_date`) and keeps the older rows (ADR-0014). Balances come from the
-- transaction fact, never from the previous snapshot. total_debits is a positive amount (ADR-0002).
-- The unique key is date_key because a run replaces whole days; matching on the account as well
-- made a rerun delete 1.8 million rows one pair at a time.
-- The post-hook refreshes planner statistics before the tests read the table.
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='date_key',
        on_schema_change='fail',
        post_hook='analyze {{ this }}',
        grants={'select': ['analyst', 'pii_reader']},
        indexes=[
            {'columns': ['account_key', 'date_key'], 'unique': True},
            {'columns': ['date_key']}
        ]
    )
}}
{% set days = var('balance_days', 90) | int %}
{% set as_of = var('as_of_date', none) %}
{% if days < 1 %}
    {{ exceptions.raise_compiler_error('balance_days must be a positive whole number') }}
{% endif %}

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
),

latest as (
    {% if as_of %}
    select cast('{{ as_of }}' as date) as last_date
    {% else %}
    select max(posting_date) as last_date from movements
    {% endif %}
),

bounds as (
    {% if is_incremental() %}
    -- Rebuild up to the newest stored day, so a backfill leaves no hole and no stored day goes
    -- stale, and start no later than the day after it.
    select
        greatest(l.last_date, s.newest_date) as last_date,
        -- with no live transaction left, rebuild the window that ends at the newest stored day
        least(
            coalesce(l.last_date, s.newest_date) - {{ days - 1 }}, s.newest_date + 1
        ) as first_date
    from latest as l
    cross join (select max(stored.balance_date) as newest_date from {{ this }} as stored) as s
    {% else %}
    select
        last_date,
        last_date - {{ days - 1 }} as first_date
    from latest
    {% endif %}
),

accounts as (
    select
        a.account_key,
        a.account_type,
        a.currency,
        b.last_date,
        greatest(b.first_date, cast(a.opened_at at time zone 'UTC' as date)) as start_date
    from {{ ref('dim_account') }} as a
    cross join bounds as b
),

brought_forward as (
    select
        a.account_key,
        sum(m.total_credits - m.total_debits) as balance
    from accounts as a
    inner join movements as m
        on m.account_key = a.account_key and m.posting_date < a.start_date
    group by a.account_key
),

days as (
    select
        a.account_key,
        a.account_type,
        a.currency,
        cast(series.day as date) as balance_date
    from accounts as a
    cross join
        lateral generate_series(
            cast(a.start_date as timestamp), cast(a.last_date as timestamp), interval '1 day'
        ) as series (day)
),

daily as (
    select
        d.account_key,
        d.account_type,
        d.currency,
        d.balance_date,
        coalesce(m.total_credits, 0) as total_credits,
        coalesce(m.total_debits, 0) as total_debits,
        coalesce(m.transaction_count, 0) as transaction_count,
        coalesce(f.balance, 0)
        + sum(coalesce(m.total_credits, 0) - coalesce(m.total_debits, 0))
            over (partition by d.account_key order by d.balance_date) as closing_balance
    from days as d
    left join movements as m
        on m.account_key = d.account_key and m.posting_date = d.balance_date
    left join brought_forward as f on f.account_key = d.account_key
)

select
    md5(concat_ws('|', account_key, to_char(balance_date, 'YYYYMMDD'))) as balance_key,
    account_key,
    cast(to_char(balance_date, 'YYYYMMDD') as integer) as date_key,
    balance_date,
    account_type,
    currency,
    cast(closing_balance - total_credits + total_debits as numeric(19, 4)) as opening_balance,
    cast(closing_balance as numeric(19, 4)) as closing_balance,
    cast(total_debits as numeric(19, 4)) as total_debits,
    cast(total_credits as numeric(19, 4)) as total_credits,
    transaction_count,
    current_timestamp as dw_insert_ts
from daily
