-- Current version of every row, soft-deleted rows included: filter on is_deleted downstream.
select
    transfer_id,
    transfer_reference,
    source_account_id,
    target_account_id,
    amount,
    currency,
    initiated_at,
    completed_at,
    status,
    description,
    source_committed_at as source_timestamp,
    is_deleted,
    deleted_at,
    dw_update_ts as staged_at
from {{ source('staging', 'stg_transfers') }}
