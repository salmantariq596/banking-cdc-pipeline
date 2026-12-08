/*
  020_reconciliation.sql: reconciliation audit tables (R-9.6). Append-only: one row per table per run.
  Idempotent. A new volume applies it on first start; for an existing one run `make warehouse-init`.
*/
CREATE TABLE IF NOT EXISTS reconciliation.layer1_source_to_cdc (
    run_id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    table_name       TEXT          NOT NULL,
    check_date       DATE          NOT NULL,
    window_end       TIMESTAMPTZ   NOT NULL,
    source_count     BIGINT        NOT NULL,
    cdc_count        BIGINT        NOT NULL,
    diff_count       BIGINT        NOT NULL,
    diff_pct         NUMERIC(12,4) NOT NULL,
    missing_count    BIGINT        NOT NULL,
    unexpected_count BIGINT        NOT NULL,
    mismatched_count BIGINT        NOT NULL,
    duplicate_count  BIGINT        NOT NULL,
    source_hash      TEXT          NOT NULL,
    cdc_hash         TEXT          NOT NULL,
    source_totals    JSONB         NOT NULL,  -- currency -> amount as a decimal string
    cdc_totals       JSONB         NOT NULL,
    status           TEXT          NOT NULL CHECK (status IN ('PASS', 'FAIL', 'INCOMPLETE')),
    checked_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);

GRANT SELECT ON reconciliation.layer1_source_to_cdc TO analyst, pii_reader;
