-- A version that ends before it starts means commit times and LSN order disagree.
select customer_id, effective_start_date, effective_end_date
from {{ ref('dim_customer') }}
where effective_end_date <= effective_start_date
