/*
  010_database.sql: create the core banking database.
  Idempotent: safe to re-run. Executed by scripts/db/init-source.sh as sa.
  Requirements: R-1.1
*/
SET NOCOUNT ON;

IF DB_ID(N'BankingDB') IS NULL
BEGIN
    PRINT 'Creating database BankingDB';
    CREATE DATABASE BankingDB;
END
GO

-- Row versioning lets readers (reconciliation queries, Debezium snapshots) avoid blocking writers.
ALTER DATABASE BankingDB SET READ_COMMITTED_SNAPSHOT ON WITH ROLLBACK IMMEDIATE;
ALTER DATABASE BankingDB SET ALLOW_SNAPSHOT_ISOLATION ON;
-- CDC reads the transaction log; FULL recovery keeps log records until the capture job reads them.
ALTER DATABASE BankingDB SET RECOVERY FULL;
GO
