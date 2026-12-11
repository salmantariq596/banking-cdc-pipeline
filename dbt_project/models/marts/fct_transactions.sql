{{
    config(
        indexes=[
            {'columns': ['transaction_key'], 'unique': True},
            {'columns': ['date_key', 'account_key']},
        ],
    )
}}
-- One row per transaction, soft-deleted rows included: filter on is_deleted when adding amounts.
-- Rebuilt in full so that customer_key always matches the rebuilt dim_customer (ADR-0013).
-- Left joins keep every transaction; a missing key fails its test instead of dropping the row.
select
    md5(cast(t.transaction_id as text)) as transaction_key,
    t.transaction_id,
    t.transaction_reference,
    a.account_key,
    c.customer_key,
    d.date_key,
    md5(t.transaction_type) as transaction_type_key,
    t.transaction_type,
    t.amount,
    t.currency,
    t.balance_after,
    t.transaction_date,
    t.posting_date,
    t.transfer_id,
    t.reversal_of_transaction_id,
    t.transaction_type = 'REVERSAL' as is_reversal,
    false as is_fraud_flagged, -- no source yet: the fraud tasks must feed it from a table
    t.channel,
    t.description,
    t.is_deleted,
    current_timestamp as dw_insert_ts
from {{ ref('stg_transactions') }} as t
left join {{ ref('dim_account') }} as a on a.account_id = t.account_id
-- the customer version in force when the transaction happened
left join {{ ref('dim_customer') }} as c
    on c.customer_id = a.customer_id
    and t.transaction_date >= c.effective_start_date
    and (t.transaction_date < c.effective_end_date or c.effective_end_date is null)
left join {{ ref('dim_date') }} as d on d.date_actual = t.posting_date
