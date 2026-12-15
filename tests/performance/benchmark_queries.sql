-- Warehouse query benchmark (Task 29). Read-only; run with `make benchmark`.
-- Each statement prints its own plan and timing. The point is to see an index scan where an index
-- should be used and to notice a regression after a model change, not an absolute number.
\timing on
-- schema under test: gold, or the scratch copy when run by `make benchmark-1m`
\if :{?schema}
\else
\set schema gold
\endif

-- pick a real (date, account) pair first, so the plan below is the lookup alone
SELECT date_key AS bench_date, account_key AS bench_account, transaction_key AS bench_key
FROM :"schema".fct_transactions ORDER BY date_key DESC LIMIT 1 \gset

\echo === 1. One account on one date (uses the (date_key, account_key) index)
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT transaction_key, amount, currency, balance_after
FROM :"schema".fct_transactions
WHERE date_key = :bench_date AND account_key = :'bench_account';

\echo === 2. Lookup by transaction key (unique index)
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT transaction_id, amount
FROM :"schema".fct_transactions
WHERE transaction_key = :'bench_key';

\echo === 3. Daily totals per currency (scan and aggregate)
EXPLAIN (ANALYZE, COSTS OFF)
SELECT date_key, currency, count(*) AS transactions, sum(amount) AS net_amount
FROM :"schema".fct_transactions
WHERE NOT is_deleted
GROUP BY date_key, currency;

\echo === 4. Transactions with the customer version in force (join to the SCD2 dimension)
EXPLAIN (ANALYZE, COSTS OFF)
SELECT c.customer_key, count(*) AS transactions
FROM :"schema".fct_transactions AS t
INNER JOIN :"schema".dim_customer AS c ON c.customer_key = t.customer_key
GROUP BY c.customer_key
ORDER BY transactions DESC
LIMIT 10;
