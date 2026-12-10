/*
  050_dbt.sql: the login dbt runs as (Task 12). Idempotent; run through psql.
  It reads the staging tables and owns what it builds in gold. It cannot change staging.
  No grants on gold views to analyst or pii_reader here: masked marts come with later tasks.
*/
\getenv transformer_password DW_TRANSFORMER_PASSWORD
\if :{?transformer_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'DW_TRANSFORMER_PASSWORD is not set; run `make up` first'; END $$;
\endif

SELECT 'CREATE ROLE dw_transformer'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dw_transformer') \gexec
ALTER ROLE dw_transformer WITH LOGIN PASSWORD :'transformer_password';

GRANT USAGE ON SCHEMA staging TO dw_transformer;
GRANT SELECT ON
    staging.stg_customers, staging.stg_accounts, staging.stg_transactions,
    staging.stg_transfers, staging.stg_reversals, staging.stg_customer_history TO dw_transformer;
GRANT USAGE, CREATE ON SCHEMA gold TO dw_transformer;
