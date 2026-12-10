-- Current version of every row, soft-deleted rows included: filter on is_deleted downstream.
select
    account_id,
    account_number,
    customer_id,
    account_type,
    currency,
    current_balance,
    credit_limit,
    status,
    opened_at,
    updated_at,
    source_committed_at as source_timestamp,
    is_deleted,
    deleted_at,
    dw_update_ts as staged_at
from {{ source('staging', 'stg_accounts') }}
