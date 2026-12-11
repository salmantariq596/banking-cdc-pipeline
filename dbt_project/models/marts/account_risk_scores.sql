-- Each account's score from the latest fraud run (R-14). A separate relation rather than a column
-- on dim_account, which is rebuilt on every run (ADR-0017).
{{ config(materialized='view', grants={'select': ['analyst', 'pii_reader']}) }}

select account_key, as_of_date, risk_score, confidence_level, detected_patterns
from {{ ref('fct_fraud_analysis') }}
where as_of_date = (select max(as_of_date) from {{ ref('fct_fraud_analysis') }})
