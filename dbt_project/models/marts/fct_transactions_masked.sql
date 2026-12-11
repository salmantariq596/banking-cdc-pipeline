-- fct_transactions for analysts. The reference and description are caller-supplied text that
-- could hold PII, so they are masked.
{{ config(materialized='view', grants={'select': ['analyst', 'pii_reader']}) }}

select
    transaction_key,
    transaction_id,
    {{ apply_pii_mask('transaction_reference') }} as transaction_reference,
    account_key,
    customer_key,
    date_key,
    transaction_type_key,
    transaction_type,
    amount,
    currency,
    balance_after,
    transaction_date,
    posting_date,
    transfer_id,
    reversal_of_transaction_id,
    is_reversal,
    is_fraud_flagged,
    channel,
    {{ apply_pii_mask('description') }} as description,
    is_deleted,
    dw_insert_ts
from {{ ref('fct_transactions') }}
