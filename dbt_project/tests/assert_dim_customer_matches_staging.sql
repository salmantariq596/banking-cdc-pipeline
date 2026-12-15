-- The current version equals the current state in staging. It differs when a Clean day was loaded
-- before the history table existed, or the two were rebuilt unevenly: run `make stage` again.
select s.customer_id
from {{ ref('stg_customers') }} as s
left join {{ ref('dim_customer') }} as d
    on d.customer_id = s.customer_id and d.is_current
where d.customer_id is null
    or (d.full_name, d.email_masked, d.phone_masked, d.national_id_hash, d.address_masked,
        d.risk_rating, d.is_deleted)
    is distinct from
    (s.full_name, s.email, s.phone_number, s.national_id, s.address, s.risk_rating, s.is_deleted)
