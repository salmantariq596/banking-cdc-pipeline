/*
  040_staging.sql: staging tables (Task 11) and the login that loads them. Idempotent; run through psql.
  stg_*  hold the latest known version of every source row, soft deletes included (rule 9).
  load_* are scratch tables: Spark writes one day there, then one transaction merges into stg_*.
  Version columns are TEXT COLLATE "C" so that LSN strings compare byte by byte, whatever the locale.
*/
\getenv loader_password DW_LOADER_PASSWORD
\if :{?loader_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'DW_LOADER_PASSWORD is not set; run `make up` first'; END $$;
\endif

CREATE TABLE IF NOT EXISTS staging.stg_customers (
    customer_id            BIGINT PRIMARY KEY,
    customer_number        TEXT,
    full_name              TEXT,
    email                  TEXT,
    phone_number           TEXT,
    national_id            TEXT,
    date_of_birth          TEXT,
    address                TEXT,
    created_at             TIMESTAMPTZ,
    updated_at             TIMESTAMPTZ,
    risk_rating            TEXT,
    cdc_op                 TEXT NOT NULL,
    source_commit_lsn      TEXT COLLATE "C" NOT NULL,
    source_change_lsn      TEXT COLLATE "C",
    source_event_serial_no BIGINT,
    source_committed_at    TIMESTAMPTZ,
    is_deleted             BOOLEAN NOT NULL,
    deleted_at             TIMESTAMPTZ,
    dw_insert_ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    dw_update_ts           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.stg_accounts (
    account_id             BIGINT PRIMARY KEY,
    account_number         TEXT,
    customer_id            BIGINT,
    account_type           TEXT,
    currency               TEXT,
    current_balance        NUMERIC(19,4),
    credit_limit           NUMERIC(19,4),
    status                 TEXT,
    opened_at              TIMESTAMPTZ,
    updated_at             TIMESTAMPTZ,
    cdc_op                 TEXT NOT NULL,
    source_commit_lsn      TEXT COLLATE "C" NOT NULL,
    source_change_lsn      TEXT COLLATE "C",
    source_event_serial_no BIGINT,
    source_committed_at    TIMESTAMPTZ,
    is_deleted             BOOLEAN NOT NULL,
    deleted_at             TIMESTAMPTZ,
    dw_insert_ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    dw_update_ts           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.stg_transactions (
    transaction_id             BIGINT PRIMARY KEY,
    transaction_reference      TEXT,
    account_id                 BIGINT,
    transaction_type           TEXT,
    amount                     NUMERIC(19,4),
    currency                   TEXT,
    balance_after              NUMERIC(19,4),
    transaction_date           TIMESTAMPTZ,
    posting_date               DATE,
    description                TEXT,
    channel                    TEXT,
    transfer_id                BIGINT,
    reversal_of_transaction_id BIGINT,
    cdc_op                     TEXT NOT NULL,
    source_commit_lsn          TEXT COLLATE "C" NOT NULL,
    source_change_lsn          TEXT COLLATE "C",
    source_event_serial_no     BIGINT,
    source_committed_at        TIMESTAMPTZ,
    is_deleted                 BOOLEAN NOT NULL,
    deleted_at                 TIMESTAMPTZ,
    dw_insert_ts               TIMESTAMPTZ NOT NULL DEFAULT now(),
    dw_update_ts               TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.stg_transfers (
    transfer_id            BIGINT PRIMARY KEY,
    transfer_reference     TEXT,
    source_account_id      BIGINT,
    target_account_id      BIGINT,
    amount                 NUMERIC(19,4),
    currency               TEXT,
    initiated_at           TIMESTAMPTZ,
    completed_at           TIMESTAMPTZ,
    status                 TEXT,
    description            TEXT,
    cdc_op                 TEXT NOT NULL,
    source_commit_lsn      TEXT COLLATE "C" NOT NULL,
    source_change_lsn      TEXT COLLATE "C",
    source_event_serial_no BIGINT,
    source_committed_at    TIMESTAMPTZ,
    is_deleted             BOOLEAN NOT NULL,
    deleted_at             TIMESTAMPTZ,
    dw_insert_ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    dw_update_ts           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.stg_reversals (
    reversal_id               BIGINT PRIMARY KEY,
    reversal_reference        TEXT,
    original_transaction_id   BIGINT,
    reversal_transaction_id   BIGINT,
    amount                    NUMERIC(19,4),
    reversed_at               TIMESTAMPTZ,
    reason                    TEXT,
    approved_by               TEXT,
    cdc_op                    TEXT NOT NULL,
    source_commit_lsn         TEXT COLLATE "C" NOT NULL,
    source_change_lsn         TEXT COLLATE "C",
    source_event_serial_no    BIGINT,
    source_committed_at       TIMESTAMPTZ,
    is_deleted                BOOLEAN NOT NULL,
    deleted_at                TIMESTAMPTZ,
    dw_insert_ts              TIMESTAMPTZ NOT NULL DEFAULT now(),
    dw_update_ts              TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every customer change event, for the SCD2 dimension (ADR-0012). Rows are only ever added.
CREATE TABLE IF NOT EXISTS staging.stg_customer_history (
    customer_id            BIGINT NOT NULL,
    customer_number        TEXT,
    full_name              TEXT,
    email                  TEXT,
    phone_number           TEXT,
    national_id            TEXT,
    date_of_birth          TEXT,
    address                TEXT,
    created_at             TIMESTAMPTZ,
    updated_at             TIMESTAMPTZ,
    risk_rating            TEXT,
    cdc_op                 TEXT NOT NULL,
    source_commit_lsn      TEXT COLLATE "C" NOT NULL,
    source_change_lsn      TEXT COLLATE "C",
    source_event_serial_no BIGINT,
    source_committed_at    TIMESTAMPTZ,
    is_deleted             BOOLEAN NOT NULL,
    deleted_at             TIMESTAMPTZ,
    dw_insert_ts           TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- the identity of a change event; snapshot rows have no change LSN
    UNIQUE NULLS NOT DISTINCT
        (customer_id, source_commit_lsn, source_change_lsn, source_event_serial_no, cdc_op)
);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.load_customer_history
    (LIKE staging.stg_customer_history);
ALTER TABLE staging.load_customer_history DROP COLUMN IF EXISTS dw_insert_ts;

-- Scratch copies without the audit columns, which the merge fills in.
DO $$
DECLARE t TEXT;
BEGIN
    FOREACH t IN ARRAY ARRAY['customers', 'accounts', 'transactions', 'transfers', 'reversals'] LOOP
        IF to_regclass('staging.load_' || t) IS NULL THEN
            EXECUTE format('CREATE UNLOGGED TABLE staging.load_%1$s (LIKE staging.stg_%1$s)', t);
            EXECUTE format('ALTER TABLE staging.load_%1$s DROP COLUMN dw_insert_ts, DROP COLUMN dw_update_ts', t);
        END IF;
    END LOOP;
END
$$;

-- Migration 2026-12-15 (ADR-0021): risk_rating on a warehouse created before it. Every statement
-- names its columns, so its position at the end of an older table does not matter.
ALTER TABLE staging.stg_customers ADD COLUMN IF NOT EXISTS risk_rating TEXT;
ALTER TABLE staging.load_customers ADD COLUMN IF NOT EXISTS risk_rating TEXT;
ALTER TABLE staging.stg_customer_history ADD COLUMN IF NOT EXISTS risk_rating TEXT;
ALTER TABLE staging.load_customer_history ADD COLUMN IF NOT EXISTS risk_rating TEXT;

SELECT 'CREATE ROLE dw_loader' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'dw_loader') \gexec
ALTER ROLE dw_loader WITH LOGIN PASSWORD :'loader_password';

GRANT USAGE ON SCHEMA staging TO dw_loader;
GRANT SELECT, INSERT, UPDATE ON
    staging.stg_customers, staging.stg_accounts, staging.stg_transactions,
    staging.stg_transfers, staging.stg_reversals TO dw_loader;
GRANT SELECT, INSERT, TRUNCATE ON
    staging.load_customers, staging.load_accounts, staging.load_transactions,
    staging.load_transfers, staging.load_reversals TO dw_loader;
-- History is append-only for the loader: no UPDATE, no DELETE.
GRANT SELECT, INSERT ON staging.stg_customer_history TO dw_loader;
GRANT SELECT, INSERT, TRUNCATE ON staging.load_customer_history TO dw_loader;
