-- One row per date the batch fraud analysis completed, whether or not it found anything. The risk
-- score view reads the latest date from here, not from the findings (R-14, ADR-0017).
{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='as_of_date',
        on_schema_change='fail',
        grants={'select': ['analyst', 'pii_reader']},
    )
}}
{% set as_of = var('as_of_date', none) %}

{% if as_of %}
select cast('{{ as_of }}' as date) as as_of_date
{% else %}
select max(posting_date) as as_of_date from {{ ref('fct_transactions') }} where not is_deleted
{% endif %}
