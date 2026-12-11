-- What analysts see of dim_account: the last four characters of the account number (R-16).
{{ config(materialized='view', grants={'select': ['analyst', 'pii_reader']}) }}

select
    account_key,
    account_id,
    {{ apply_pii_mask('account_number_masked', keep_last=4) }} as account_number_masked,
    customer_id,
    customer_key,
    account_type,
    currency,
    status,
    opened_at,
    is_deleted,
    dw_insert_ts
from {{ ref('dim_account') }}
