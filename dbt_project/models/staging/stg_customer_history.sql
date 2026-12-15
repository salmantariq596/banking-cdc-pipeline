-- Every customer change event, oldest to newest by the LSN columns (ADR-0005).
select
    customer_id,
    customer_number,
    full_name,
    email,
    phone_number,
    national_id,
    address,
    risk_rating,
    created_at,
    cdc_op,
    source_commit_lsn,
    source_change_lsn,
    source_event_serial_no,
    source_committed_at,
    is_deleted,
    deleted_at
from {{ source('staging', 'stg_customer_history') }}
