-- SCD type 2 customer dimension (R-7). The PII values are the keyed pseudonyms made at Bronze
-- ingestion (ADR-0004), so nothing is masked here; a test fails if a clear value ever arrives.
{{ config(grants={'select': ['pii_auditor']}) }}

select
    md5(concat_ws(
        '|',
        customer_id,
        source_commit_lsn,
        coalesce(source_change_lsn, ''),
        coalesce(source_event_serial_no, 0)
    )) as customer_key,
    customer_id,
    customer_number,
    full_name,
    email as email_masked,
    phone_number as phone_masked,
    national_id as national_id_hash,
    address as address_masked,
    risk_rating,
    effective_start_date,
    effective_end_date,
    is_current,
    is_deleted,
    deleted_at
from {{ ref('int_customer_scd2') }}
