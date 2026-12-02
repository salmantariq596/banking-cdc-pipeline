/*
  040_cdc.sql: enable SQL Server Change Data Capture on BankingDB and every core table.
  Idempotent. Requires sysadmin (sa) and SQL Server Agent (MSSQL_AGENT_ENABLED=true) for the
  capture and cleanup jobs.

  Access to change data is gated by the cdc_reader role (the Debezium login joins it in 050).
  Change-table retention is 7 days (default is 3), so reconciliation can look back a full week.
  Requirements: R-2.1, R-2.2, R-2.3. Design review B15, C9.
*/
SET NOCOUNT ON;
USE BankingDB;
GO

IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'BankingDB' AND is_cdc_enabled = 1)
BEGIN
    PRINT 'Enabling CDC on BankingDB';
    EXEC sys.sp_cdc_enable_db;
END
GO

IF DATABASE_PRINCIPAL_ID(N'cdc_reader') IS NULL
    CREATE ROLE cdc_reader;
GO

DECLARE @tables TABLE (ordinal INT PRIMARY KEY, table_name SYSNAME NOT NULL);
INSERT INTO @tables (ordinal, table_name)
VALUES (1, N'CUSTOMERS'), (2, N'ACCOUNTS'), (3, N'TRANSFERS'), (4, N'TRANSACTIONS'), (5, N'REVERSALS');

DECLARE @i INT = 1, @table SYSNAME;
WHILE @i <= 5
BEGIN
    SELECT @table = table_name FROM @tables WHERE ordinal = @i;

    IF NOT EXISTS (
        SELECT 1 FROM sys.tables
        WHERE name = @table AND SCHEMA_NAME(schema_id) = N'dbo' AND is_tracked_by_cdc = 1
    )
    BEGIN
        PRINT CONCAT('Enabling CDC on dbo.', @table);
        EXEC sys.sp_cdc_enable_table
            @source_schema = N'dbo',
            @source_name = @table,
            @role_name = N'cdc_reader',
            @supports_net_changes = 0;
    END

    SET @i += 1;
END
GO

-- Keep change rows for 7 days (value in minutes).
EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 10080;
GO
