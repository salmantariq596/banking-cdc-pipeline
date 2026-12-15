-- Scratch copy of the transaction fact at about 1M rows (Task 26), for `make benchmark-1m`.
-- Three copies of gold.fct_transactions with suffixed keys, so each copy is a separate set of
-- accounts and customers and an indexed lookup stays as selective as on the real data.
-- Only customer_key is copied from the customer dimension: no PII leaves gold. Like
-- gold.dim_customer, the copy has no index. `make benchmark-1m` drops the copy even on failure.
\set ON_ERROR_STOP on
DROP SCHEMA IF EXISTS bench_1m CASCADE;
CREATE SCHEMA bench_1m;

CREATE TABLE bench_1m.fct_transactions (LIKE gold.fct_transactions INCLUDING ALL);
INSERT INTO bench_1m.fct_transactions (
    transaction_key, transaction_id, transaction_reference, account_key, customer_key, date_key,
    transaction_type_key, transaction_type, amount, currency, balance_after, transaction_date,
    posting_date, transfer_id, reversal_of_transaction_id, is_reversal, is_fraud_flagged, channel,
    description, is_deleted, dw_insert_ts
)
SELECT
    t.transaction_key || s.suffix, t.transaction_id, t.transaction_reference || s.suffix,
    t.account_key || s.suffix, t.customer_key || s.suffix, t.date_key, t.transaction_type_key,
    t.transaction_type, t.amount, t.currency, t.balance_after, t.transaction_date, t.posting_date,
    t.transfer_id, t.reversal_of_transaction_id, t.is_reversal, t.is_fraud_flagged, t.channel,
    t.description, t.is_deleted, t.dw_insert_ts
FROM gold.fct_transactions AS t
CROSS JOIN (VALUES (''), ('-c1'), ('-c2')) AS s (suffix);

CREATE TABLE bench_1m.dim_customer AS
SELECT c.customer_key || s.suffix AS customer_key
FROM gold.dim_customer AS c
CROSS JOIN (VALUES (''), ('-c1'), ('-c2')) AS s (suffix);

ANALYZE bench_1m.fct_transactions;
ANALYZE bench_1m.dim_customer;
SELECT count(*) AS benchmark_rows FROM bench_1m.fct_transactions;
\set schema bench_1m
