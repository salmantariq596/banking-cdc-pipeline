-- A masked view must never show a stored value (R-16.2).
select c.customer_key
from {{ ref('dim_customer_masked') }} as c
where
    coalesce(c.full_name, '****') <> '****'
    or coalesce(c.email_masked, '****') <> '****'
    or coalesce(c.phone_masked, '****') <> '****'
    or coalesce(c.national_id_hash, '****') <> '****'
    or coalesce(c.address_masked, '****') <> '****'
union all
select a.account_key
from {{ ref('dim_account_masked') }} as a
where length(a.account_number_masked) > 8
union all
select t.transaction_key
from {{ ref('fct_transactions_masked') }} as t
where
    coalesce(t.transaction_reference, '****') <> '****'
    or coalesce(t.description, '****') <> '****'
