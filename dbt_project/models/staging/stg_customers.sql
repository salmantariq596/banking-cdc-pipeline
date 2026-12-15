-- Current version of every row, soft-deleted rows included: filter on is_deleted downstream.
select
    customer_id,
    customer_number,
    full_name,
    email,
    phone_number,
    national_id,
    date_of_birth,
    address,
    created_at,
    updated_at,
    risk_rating,
    source_committed_at as source_timestamp,
    is_deleted,
    deleted_at,
    dw_update_ts as staged_at
from {{ source('staging', 'stg_customers') }}
