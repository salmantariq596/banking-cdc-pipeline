/*
  030_reconciliation_writer.sql: login that records reconciliation results. It can add rows to the
  audit table and nothing else, so a leaked password cannot rewrite or read past results.
  Idempotent; re-running applies the current RECON_WRITER_PASSWORD. Run through psql.
*/
\getenv writer_password RECON_WRITER_PASSWORD
\if :{?writer_password}
\else
DO $$ BEGIN RAISE EXCEPTION 'RECON_WRITER_PASSWORD is not set; run `make up` first'; END $$;
\endif

SELECT 'CREATE ROLE recon_writer'
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'recon_writer') \gexec
ALTER ROLE recon_writer WITH LOGIN PASSWORD :'writer_password';

GRANT USAGE ON SCHEMA reconciliation TO recon_writer;
GRANT INSERT ON reconciliation.layer1_source_to_cdc TO recon_writer;
