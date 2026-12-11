/*
  100_grafana.sql: read-only login for Grafana dashboards (Task 28). Idempotent; run through psql.
  Member of `analyst`, so it sees masked views and aggregates only, never stored PII.
*/
\getenv grafana_password GRAFANA_DB_PASSWORD
\if :{?grafana_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'GRAFANA_DB_PASSWORD is not set; run `make up` first'; END $$;
\endif

SELECT 'CREATE ROLE grafana' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana') \gexec
ALTER ROLE grafana WITH LOGIN PASSWORD :'grafana_password';
GRANT analyst TO grafana;
GRANT SELECT ON ALL TABLES IN SCHEMA monitoring, reconciliation TO grafana;
GRANT USAGE ON SCHEMA monitoring, reconciliation, gold TO grafana;
