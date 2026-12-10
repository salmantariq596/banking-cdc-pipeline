-- Current version of every row, soft-deleted rows included: filter on is_deleted downstream.
-- The source table has no currency: it is the currency of the reversed transaction.
select
    r.reversal_id,
    r.reversal_reference,
    r.original_transaction_id,
    r.reversal_transaction_id,
    r.amount,
    r.reversed_at,
    r.reason,
    r.approved_by,
    t.currency,
    r.source_committed_at as source_timestamp,
    r.is_deleted,
    r.deleted_at,
    r.dw_update_ts as staged_at
from {{ source('staging', 'stg_reversals') }} as r
left join {{ source('staging', 'stg_transactions') }} as t
    on t.transaction_id = r.original_transaction_id
