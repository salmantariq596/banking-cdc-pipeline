/*
  050_security.sql: least-privilege logins.
  Idempotent; re-running rotates passwords to the current .env values.
  sqlcmd variables (supplied by scripts/db/init-source.sh): DEBEZIUM_DB_PASSWORD, APP_DB_PASSWORD, RECON_DB_PASSWORD

    debezium     reads source tables and change tables (CDC gating role). No write access.
    banking_app  data generator and simulator: EXECUTE on public procedures, SELECT on the few
                 non-PII columns it needs to pick accounts. It cannot write tables directly, so
                 every change goes through the procedures' business rules.
    reconciler   reconciliation: log positions, keys and amounts in the change tables. No PII.
*/
SET NOCOUNT ON;
USE master;
GO

IF SUSER_ID(N'debezium') IS NULL
    CREATE LOGIN debezium WITH PASSWORD = N'$(DEBEZIUM_DB_PASSWORD)', DEFAULT_DATABASE = BankingDB, CHECK_POLICY = ON;
ELSE
    ALTER LOGIN debezium WITH PASSWORD = N'$(DEBEZIUM_DB_PASSWORD)';
GO

-- Read-only server DMV access so Debezium can report a stopped SQL Server Agent (otherwise CDC
-- capture stops silently). sys.sp_cdc_help_jobs would need db_owner, which a CDC reader must not
-- have: Debezium logs one harmless warning about it at startup.
GRANT VIEW SERVER PERFORMANCE STATE TO debezium;
GO

IF SUSER_ID(N'banking_app') IS NULL
    CREATE LOGIN banking_app WITH PASSWORD = N'$(APP_DB_PASSWORD)', DEFAULT_DATABASE = BankingDB, CHECK_POLICY = ON;
ELSE
    ALTER LOGIN banking_app WITH PASSWORD = N'$(APP_DB_PASSWORD)';
GO

USE BankingDB;
GO

-- Debezium: snapshot reads and change-table reads (verified with the connector in Task 4).
IF DATABASE_PRINCIPAL_ID(N'debezium') IS NULL
    CREATE USER debezium FOR LOGIN debezium;
GO
ALTER ROLE cdc_reader ADD MEMBER debezium;
GRANT SELECT ON SCHEMA::dbo TO debezium;
GRANT SELECT ON SCHEMA::cdc TO debezium;
GRANT VIEW DATABASE STATE TO debezium;
GO

-- Application: procedures only.
IF DATABASE_PRINCIPAL_ID(N'app_executor') IS NULL
    CREATE ROLE app_executor;
GO
GRANT EXECUTE ON dbo.sp_create_customer TO app_executor;
GRANT EXECUTE ON dbo.sp_open_account TO app_executor;
GRANT EXECUTE ON dbo.sp_process_transaction TO app_executor;
GRANT EXECUTE ON dbo.sp_process_transfer TO app_executor;
GRANT EXECUTE ON dbo.sp_reverse_transaction TO app_executor;
GRANT EXECUTE ON dbo.sp_update_customer_contact TO app_executor;
-- Column-level reads only, no PII.
GRANT SELECT ON dbo.CUSTOMERS (customer_id) TO app_executor;
GRANT SELECT ON dbo.ACCOUNTS (account_id, customer_id, account_type, currency, status, current_balance, credit_limit) TO app_executor;
GRANT SELECT ON dbo.TRANSACTIONS (transaction_id, account_id, transaction_type, transaction_date, transfer_id, reversal_of_transaction_id) TO app_executor;
GO

IF DATABASE_PRINCIPAL_ID(N'banking_app') IS NULL
    CREATE USER banking_app FOR LOGIN banking_app;
GO
ALTER ROLE app_executor ADD MEMBER banking_app;
GO

-- Reconciliation (Task 6): column-level reads of the change tables, so no PII is visible.
USE master;
GO
IF SUSER_ID(N'reconciler') IS NULL
    CREATE LOGIN reconciler WITH PASSWORD = N'$(RECON_DB_PASSWORD)', DEFAULT_DATABASE = BankingDB, CHECK_POLICY = ON;
ELSE
    ALTER LOGIN reconciler WITH PASSWORD = N'$(RECON_DB_PASSWORD)';
GO
USE BankingDB;
GO
IF DATABASE_PRINCIPAL_ID(N'reconciler') IS NULL
    CREATE USER reconciler FOR LOGIN reconciler;
GO
-- CUSTOMERS can have two capture instances during a column rollout (ADR-0021, 040_cdc.sql), and
-- the old one disappears when it is disabled: grant on whichever change tables exist.
IF OBJECT_ID(N'cdc.dbo_CUSTOMERS_CT') IS NOT NULL
    EXEC (N'GRANT SELECT ON cdc.dbo_CUSTOMERS_CT (__$start_lsn, __$seqval, __$operation, customer_id) TO reconciler;');
IF OBJECT_ID(N'cdc.dbo_CUSTOMERS_v2_CT') IS NOT NULL
    EXEC (N'GRANT SELECT ON cdc.dbo_CUSTOMERS_v2_CT (__$start_lsn, __$seqval, __$operation, customer_id) TO reconciler;');
GRANT SELECT ON cdc.dbo_ACCOUNTS_CT (__$start_lsn, __$seqval, __$operation, account_id) TO reconciler;
GRANT SELECT ON cdc.dbo_TRANSACTIONS_CT (__$start_lsn, __$seqval, __$operation, transaction_id, amount, currency) TO reconciler;
GRANT SELECT ON cdc.dbo_TRANSFERS_CT (__$start_lsn, __$seqval, __$operation, transfer_id, amount, currency) TO reconciler;
GRANT SELECT ON cdc.dbo_REVERSALS_CT (__$start_lsn, __$seqval, __$operation, reversal_id) TO reconciler;
GRANT SELECT ON cdc.lsn_time_mapping TO reconciler;
GRANT SELECT ON cdc.change_tables TO reconciler;
GO
