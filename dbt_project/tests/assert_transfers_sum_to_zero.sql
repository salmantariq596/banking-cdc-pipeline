-- Both legs of a transfer cancel out in one currency, reversals included (R-11.6).
select transfer_id
from {{ ref('fct_transactions') }}
where transfer_id is not null and not is_deleted
group by transfer_id, currency
having sum(amount) <> 0
