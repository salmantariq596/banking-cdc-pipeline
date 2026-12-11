-- Current state of every account (type 1). customer_key is the customer's current version;
-- facts carry the version that applied when the transaction happened.
-- The account number is the keyed pseudonym made at Bronze ingestion (ADR-0004).
{{ config(grants={'select': ['pii_auditor']}) }}

select
    md5(cast(a.account_id as text)) as account_key,
    a.account_id,
    a.account_number as account_number_masked,
    a.customer_id,
    c.customer_key,
    a.account_type,
    a.currency,
    a.status,
    a.opened_at,
    a.is_deleted,
    current_timestamp as dw_insert_ts
from {{ ref('stg_accounts') }} as a
left join {{ ref('dim_customer') }} as c
    on c.customer_id = a.customer_id and c.is_current
