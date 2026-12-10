-- Keyed HMAC-SHA256 pseudonyms are 64 hex characters; anything else is clear text.
select customer_key
from {{ ref('dim_customer') }}
where full_name !~ '^[0-9a-f]{64}$'
    or email_masked !~ '^[0-9a-f]{64}$'
    or phone_masked !~ '^[0-9a-f]{64}$'
    or national_id_hash !~ '^[0-9a-f]{64}$'
    or address_masked !~ '^[0-9a-f]{64}$'
