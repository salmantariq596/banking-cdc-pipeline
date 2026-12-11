/*
  080_monitoring.sql: pipeline health samples (Task 23). Append-only. Idempotent.
*/
CREATE TABLE IF NOT EXISTS monitoring.kafka_metrics (
    group_id    TEXT        NOT NULL,
    topic       TEXT        NOT NULL,
    partition   INTEGER     NOT NULL,
    lag         BIGINT      NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS kafka_metrics_recorded_at ON monitoring.kafka_metrics (recorded_at);

CREATE TABLE IF NOT EXISTS monitoring.connector_status (
    connector_name TEXT        NOT NULL,
    status         TEXT        NOT NULL,
    recorded_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

GRANT USAGE ON SCHEMA monitoring TO recon_writer, analyst, pii_reader;
GRANT INSERT ON monitoring.kafka_metrics, monitoring.connector_status TO recon_writer;
GRANT SELECT ON monitoring.kafka_metrics, monitoring.connector_status TO analyst, pii_reader;
