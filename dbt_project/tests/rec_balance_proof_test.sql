-- R-12.3, R-12.6: any discrepancy fails the build and names the account or transfer.
select check_name, account_key, transfer_id, balance_date, currency, expected, actual
from {{ ref('rec_balance_proof') }}
