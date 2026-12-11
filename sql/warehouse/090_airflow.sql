/*
  090_airflow.sql: Airflow's own metadata database and login (Task 21). Idempotent; run through psql.
  It is separate from the warehouse: this login has no grant on any warehouse schema.
*/
\getenv airflow_password AIRFLOW_DB_PASSWORD
\if :{?airflow_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'AIRFLOW_DB_PASSWORD is not set; run `make up` first'; END $$;
\endif

SELECT 'CREATE ROLE airflow'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'airflow') \gexec
ALTER ROLE airflow WITH LOGIN PASSWORD :'airflow_password';
SELECT 'CREATE DATABASE airflow OWNER airflow'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'airflow') \gexec
