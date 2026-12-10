-- Current version of every row, soft-deleted rows included: filter on is_deleted downstream.
select
    reversal_id,
    reversal_reference,
    original_transaction_id,
    reversal_transaction_id,
    amount,
    reversed_at,
    reason,
    approved_by,
    source_committed_at as source_timestamp,
    is_deleted,
    deleted_at,
    dw_update_ts as staged_at
from {{ source('staging', 'stg_reversals') }}
