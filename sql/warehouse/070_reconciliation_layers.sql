/*
  070_reconciliation_layers.sql: audit trail for every reconciliation layer (Tasks 17-20, R-9.6).
  Append-only: recon_writer can only insert. Idempotent.
*/
CREATE TABLE IF NOT EXISTS reconciliation.rec_runs (
    run_id     UUID        PRIMARY KEY,
    run_type   TEXT        NOT NULL,
    check_date DATE        NOT NULL,
    start_time TIMESTAMPTZ NOT NULL,
    end_time   TIMESTAMPTZ NOT NULL,
    status     TEXT        NOT NULL CHECK (status IN ('PASS', 'FAIL', 'INCOMPLETE'))
);
-- NULL = the whole day was checked; set = a partial run (--until) that stopped at this time.
ALTER TABLE reconciliation.rec_runs ADD COLUMN IF NOT EXISTS window_end TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS reconciliation.rec_results (
    result_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id     UUID          NOT NULL REFERENCES reconciliation.rec_runs (run_id),
    layer      SMALLINT      NOT NULL CHECK (layer BETWEEN 1 AND 4),
    table_name TEXT          NOT NULL,
    check_date DATE          NOT NULL,
    status     TEXT          NOT NULL CHECK (status IN ('PASS', 'FAIL', 'INCOMPLETE')),
    diff_pct   NUMERIC(12,4) NOT NULL
);

CREATE TABLE IF NOT EXISTS reconciliation.rec_exceptions (
    exception_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id       UUID        NOT NULL REFERENCES reconciliation.rec_runs (run_id),
    layer        SMALLINT    NOT NULL CHECK (layer BETWEEN 1 AND 4),
    severity     TEXT        NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    message      TEXT        NOT NULL,
    details      JSONB       NOT NULL,  -- counts, offsets and currency totals; never PII
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS reconciliation.layer2_cdc_to_landing (
    run_id               UUID          NOT NULL REFERENCES reconciliation.rec_runs (run_id),
    topic                TEXT          NOT NULL,
    partition            INTEGER       NOT NULL,
    check_date           DATE          NOT NULL,
    kafka_offset_count   BIGINT        NOT NULL,
    parquet_record_count BIGINT        NOT NULL,
    diff_count           BIGINT        NOT NULL,
    diff_pct             NUMERIC(12,4) NOT NULL,
    duplicate_count      BIGINT        NOT NULL,
    status               TEXT          NOT NULL CHECK (status IN ('PASS', 'FAIL', 'INCOMPLETE')),
    checked_at           TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, topic, partition)
);

CREATE TABLE IF NOT EXISTS reconciliation.layer3_landing_to_warehouse (
    run_id           UUID          NOT NULL REFERENCES reconciliation.rec_runs (run_id),
    table_name       TEXT          NOT NULL,
    check_date       DATE          NOT NULL,
    bronze_count     BIGINT        NOT NULL,
    silver_count     BIGINT        NOT NULL,
    clean_count      BIGINT        NOT NULL,
    quarantine_count BIGINT        NOT NULL,
    duplicate_count  BIGINT        NOT NULL,
    staging_count    BIGINT        NOT NULL,
    acceptance_rate  NUMERIC(7,4)  NOT NULL,
    diff_count       BIGINT        NOT NULL,
    diff_pct         NUMERIC(12,4) NOT NULL,
    status           TEXT          NOT NULL CHECK (status IN ('PASS', 'FAIL', 'INCOMPLETE')),
    checked_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, table_name)
);

CREATE OR REPLACE VIEW reconciliation.vw_latest_rec_status AS
SELECT DISTINCT ON (s.layer, s.table_name, s.check_date)
    s.layer, s.table_name, s.check_date, s.status, s.diff_pct, r.run_id, r.end_time
FROM reconciliation.rec_results AS s
INNER JOIN reconciliation.rec_runs AS r ON r.run_id = s.run_id
WHERE r.window_end IS NULL  -- a partial run never replaces the full-day result
ORDER BY s.layer, s.table_name, s.check_date, r.end_time DESC;

CREATE OR REPLACE VIEW reconciliation.vw_rec_history AS
SELECT r.end_time, s.layer, s.table_name, s.check_date, s.status, s.diff_pct, r.run_id,
       r.window_end
FROM reconciliation.rec_results AS s
INNER JOIN reconciliation.rec_runs AS r ON r.run_id = s.run_id
WHERE r.end_time >= now() - INTERVAL '30 days';

GRANT INSERT ON
    reconciliation.rec_runs, reconciliation.rec_results, reconciliation.rec_exceptions,
    reconciliation.layer2_cdc_to_landing, reconciliation.layer3_landing_to_warehouse
TO recon_writer;
-- dw_transformer reads the run history so the fraud DAG can wait for a finished day.
GRANT SELECT ON reconciliation.rec_runs TO dw_transformer;
GRANT USAGE ON SCHEMA reconciliation TO dw_transformer;
GRANT SELECT ON
    reconciliation.rec_runs, reconciliation.rec_results, reconciliation.rec_exceptions,
    reconciliation.layer2_cdc_to_landing, reconciliation.layer3_landing_to_warehouse,
    reconciliation.vw_latest_rec_status, reconciliation.vw_rec_history
TO analyst, pii_reader;
