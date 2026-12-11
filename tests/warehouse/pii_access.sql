-- Checks the role grants on a warehouse that dbt has built (R-16). Run by `make test-pii`
-- as the database owner. Raises on the first failure and leaves nothing behind.
\set ON_ERROR_STOP on
BEGIN;

CREATE FUNCTION pg_temp.expect_denied(statement TEXT) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE statement;
    RAISE EXCEPTION 'allowed but should be denied: %', statement;
EXCEPTION WHEN insufficient_privilege THEN
    NULL;
END
$$;

SET ROLE analyst;
SELECT count(*) FROM gold.dim_customer_masked;
SELECT count(*) FROM gold.dim_account_masked;
SELECT count(*) FROM gold.fct_transactions_masked;
SELECT count(*) FROM gold.fct_daily_balances;
SELECT pg_temp.expect_denied('SELECT 1 FROM gold.dim_customer');
SELECT pg_temp.expect_denied('SELECT 1 FROM gold.dim_account');
SELECT pg_temp.expect_denied('SELECT 1 FROM gold.fct_transactions');
SELECT pg_temp.expect_denied('SELECT 1 FROM gold.stg_customers');
SELECT pg_temp.expect_denied('SELECT 1 FROM staging.stg_customers');
SELECT pg_temp.expect_denied('SELECT 1 FROM audit.pii_access_log');
SELECT pg_temp.expect_denied('SELECT * FROM audit.read_customer_pii(1, ''test'')');

RESET ROLE;
SET ROLE pii_reader;
SELECT count(*) FROM gold.dim_customer_masked;
SELECT pg_temp.expect_denied('SELECT 1 FROM gold.dim_customer');
SELECT pg_temp.expect_denied('DELETE FROM audit.pii_access_log');
SELECT count(*) FROM audit.read_customer_pii(1, 'access test');
SELECT count(*) FROM audit.read_account_pii(1, 'access test');

RESET ROLE;
DO $$
BEGIN
    IF (SELECT count(*) FROM audit.pii_access_log WHERE reason = 'access test') <> 2 THEN
        RAISE EXCEPTION 'both reads must be logged';
    END IF;
END
$$;

ROLLBACK;
\echo 'pii access checks passed'
