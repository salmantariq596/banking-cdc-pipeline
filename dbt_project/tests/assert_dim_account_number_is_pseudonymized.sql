-- Keyed HMAC-SHA256 pseudonyms are 64 hex characters; anything else is clear text.
select account_key
from {{ ref('dim_account') }}
where account_number_masked !~ '^[0-9a-f]{64}$'
