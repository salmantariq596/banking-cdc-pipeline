-- Current version of every row, soft-deleted rows included: filter on is_deleted downstream.
select
    transaction_id,
    transaction_reference,
    account_id,
    transaction_type,
    amount,
    currency,
    balance_after,
    transaction_date,
    posting_date,
    description,
    channel,
    transfer_id,
    reversal_of_transaction_id,
    source_committed_at as source_timestamp,
    is_deleted,
    deleted_at,
    dw_update_ts as staged_at
from {{ source('staging', 'stg_transactions') }}
