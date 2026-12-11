-- Batch fraud patterns per account for one run date (R-14, ADR-0017). Only accounts with at least
-- one pattern get a row. The run date is `as_of_date`, or the last posting date; never the clock.
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='as_of_date',
        pre_hook="{% if is_incremental() %}delete from {{ this }} where as_of_date = {% if var('as_of_date', none) %}cast('{{ var('as_of_date') }}' as date){% else %}(select max(posting_date) from {{ ref('fct_transactions') }} where not is_deleted){% endif %}{% endif %}",
        on_schema_change='fail',
        indexes=[{'columns': ['account_key', 'as_of_date'], 'unique': True}],
        grants={'select': ['analyst', 'pii_reader']},
    )
}}
{% set as_of = var('as_of_date', none) %}

with movements as (
    select account_key, posting_date, transaction_date, amount
    from {{ ref('fct_transactions') }}
    where not is_deleted
),

run as (
    {% if as_of %}
    select cast('{{ as_of }}' as date) as as_of_date
    {% else %}
    select max(posting_date) as as_of_date from movements
    {% endif %}
),

history as (
    select m.*, r.as_of_date - m.posting_date as age_days
    from movements as m
    cross join run as r
    where m.posting_date <= r.as_of_date
),

activity as (
    select
        account_key,
        count(*) filter (where age_days < 7) as transactions_7d,
        coalesce(sum(-amount) filter (where amount < 0 and age_days < 30), 0) as outflow_30d,
        coalesce(sum(-amount) filter (where amount < 0 and age_days between 30 and 119), 0) / 3
            as usual_outflow_30d,
        min(posting_date) filter (where age_days < 30) as first_recent_day,
        max(posting_date) filter (where age_days >= 30) as last_earlier_day,
        count(*) filter (
            where age_days < 30 and extract(hour from transaction_date at time zone 'UTC') < 5
        ) as night_30d,
        count(*) filter (where age_days >= 30) as earlier_count,
        count(*) filter (
            where age_days >= 30 and extract(hour from transaction_date at time zone 'UTC') < 5
        ) as earlier_night
    from history
    group by account_key
),

peers as (
    select
        a.account_key,
        (a.outflow_30d - avg(a.outflow_30d) over peer_group)
        / nullif(stddev_samp(a.outflow_30d) over peer_group, 0) as peer_sigmas
    from activity as a
    inner join {{ ref('dim_account') }} as d on d.account_key = a.account_key
    window peer_group as (partition by d.account_type, d.currency)
),

transfers as (
    select
        md5(cast(t.source_account_id as text)) as source_key,
        md5(cast(t.target_account_id as text)) as target_key,
        t.completed_at
    from {{ ref('stg_transfers') }} as t
    cross join run as r
    where
        t.status = 'COMPLETED'
        and not t.is_deleted
        and cast(t.completed_at at time zone 'UTC' as date) between r.as_of_date - 29 and r.as_of_date
),

-- A to B to C and back to A, each hop after the one before.
cycles as (
    select ab.source_key as a, ab.target_key as b, bc.target_key as c
    from transfers as ab
    inner join transfers as bc
        on bc.source_key = ab.target_key and bc.completed_at > ab.completed_at
    inner join transfers as ca
        on ca.source_key = bc.target_key
        and ca.target_key = ab.source_key
        and ca.completed_at > bc.completed_at
    where bc.target_key <> ab.source_key
),

circular as (
    select a as account_key from cycles
    union
    select b from cycles
    union
    select c from cycles
),

collectors as (
    select target_key as account_key
    from transfers
    group by target_key
    having count(distinct source_key) >= {{ var('linked_sources', 10) }}
),

flags as (
    select a.account_key, 'circular_transfers' as pattern, 50 as weight
    from circular as a
    union all
    select account_key, 'multi_day_velocity', 25
    from activity
    where transactions_7d > {{ var('velocity_7d', 50) }}
    union all
    select account_key, 'peer_deviation', 25
    from peers
    where peer_sigmas > {{ var('peer_sigmas', 5) }}
    union all
    select account_key, 'many_linked_senders', 25
    from collectors
    union all
    select account_key, 'dormant_reactivation', 20
    from activity
    where first_recent_day - last_earlier_day > {{ var('dormant_days', 90) }}
    union all
    select account_key, 'behaviour_change', 20
    from activity
    where usual_outflow_30d > 0 and outflow_30d > 5 * usual_outflow_30d
    union all
    select account_key, 'unusual_hour', 10
    from activity
    where night_30d > 0 and earlier_count >= 20 and earlier_night = 0
),

scored as (
    select
        account_key,
        string_agg(pattern, ',' order by pattern) as detected_patterns,
        least(sum(weight), 100) as risk_score,
        count(*) as pattern_count
    from flags
    group by account_key
)

select
    s.account_key,
    r.as_of_date,
    s.detected_patterns,
    cast(s.risk_score as integer) as risk_score,
    case
        when s.pattern_count >= 3 then 'HIGH'
        when s.pattern_count = 2 then 'MEDIUM'
        else 'LOW'
    end as confidence_level,
    current_timestamp as dw_insert_ts
from scored as s
cross join run as r
