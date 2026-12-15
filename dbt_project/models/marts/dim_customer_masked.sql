-- What analysts see of dim_customer (R-16, ADR-0015). Stored values: audit.read_customer_pii().
{{ config(materialized='view', grants={'select': ['analyst', 'pii_reader']}) }}

select
    customer_key,
    customer_id,
    customer_number,
    {{ apply_pii_mask('full_name') }} as full_name,
    {{ apply_pii_mask('email_masked') }} as email_masked,
    {{ apply_pii_mask('phone_masked') }} as phone_masked,
    {{ apply_pii_mask('national_id_hash') }} as national_id_hash,
    {{ apply_pii_mask('address_masked') }} as address_masked,
    risk_rating,  -- not PII (ADR-0021)
    effective_start_date,
    effective_end_date,
    is_current,
    is_deleted,
    deleted_at
from {{ ref('dim_customer') }}
