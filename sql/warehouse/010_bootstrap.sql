/*
  010_bootstrap.sql: PostgreSQL warehouse bootstrap (runs once, on an empty data volume).
  Schemas follow the warehouse layers; roles are NOLOGIN groups that real users join.
  Tables arrive with their tasks (staging: Task 11, marts: Tasks 12-16, reconciliation: Tasks 6, 17-20).
*/
CREATE SCHEMA IF NOT EXISTS staging;         -- Silver data loaded into the warehouse
CREATE SCHEMA IF NOT EXISTS gold;            -- dbt marts (dimensions, facts)
CREATE SCHEMA IF NOT EXISTS reconciliation;  -- reconciliation runs and results
CREATE SCHEMA IF NOT EXISTS monitoring;      -- pipeline health metrics
CREATE SCHEMA IF NOT EXISTS audit;           -- PII access log (ADR-0004)

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'analyst') THEN
        CREATE ROLE analyst NOLOGIN;      -- masked views only
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pii_reader') THEN
        CREATE ROLE pii_reader NOLOGIN;   -- unmasked access, audited
    END IF;
END
$$;

REVOKE ALL ON SCHEMA staging, audit FROM PUBLIC;
GRANT USAGE ON SCHEMA gold, reconciliation TO analyst, pii_reader;
