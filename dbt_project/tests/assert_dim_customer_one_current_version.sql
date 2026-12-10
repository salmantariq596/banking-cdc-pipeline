-- Every customer in the history has exactly one current version.
select h.customer_id
from {{ ref('stg_customer_history') }} as h
left join {{ ref('dim_customer') }} as d
    on d.customer_id = h.customer_id and d.is_current
group by h.customer_id
having count(distinct d.customer_key) <> 1
