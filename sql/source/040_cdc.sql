/*
  040_cdc.sql: enable SQL Server Change Data Capture on BankingDB and every core table.
  Idempotent. Requires sysadmin (sa) and SQL Server Agent (MSSQL_AGENT_ENABLED=true) for the
  capture and cleanup jobs.

  Access to change data is gated by the cdc_reader role (the Debezium login joins it in 050).
  Change-table retention is 7 days (default is 3), so reconciliation can look back a full week.
  The capture job scans the log continuously (pollinginterval 0, default 5 s): with the default,
  commit-to-Kafka latency was 1-5 s; with 0 it is p95 ~0.7 s (R-2.4). Idle CPU did not change.
  Requirements: R-2.1, R-2.2, R-2.3, R-2.4. Design review B15, C9.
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

-- Continuous log scanning for sub-second CDC latency. Job parameters only take effect after a
-- restart; sp_cdc_stop_job is asynchronous, so wait for the job to stop before starting it again.
IF EXISTS (
    SELECT 1 FROM msdb.dbo.cdc_jobs
    WHERE database_id = DB_ID() AND job_type = N'capture' AND pollinginterval <> 0
)
BEGIN
    PRINT 'Setting the capture job to scan continuously (pollinginterval = 0)';
    EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 0;

    DECLARE @job_id UNIQUEIDENTIFIER =
        (SELECT job_id FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture');
    DECLARE @running BIT = IIF(EXISTS (
        SELECT 1 FROM msdb.dbo.sysjobactivity
        WHERE job_id = @job_id
          AND session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
          AND start_execution_date IS NOT NULL AND stop_execution_date IS NULL
    ), 1, 0);

    IF @running = 1
    BEGIN
        EXEC sys.sp_cdc_stop_job @job_type = N'capture';
        DECLARE @waited INT = 0;
        WHILE @waited < 60 AND EXISTS (
            SELECT 1 FROM msdb.dbo.sysjobactivity
            WHERE job_id = @job_id
              AND session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
              AND start_execution_date IS NOT NULL AND stop_execution_date IS NULL
        )
        BEGIN
            WAITFOR DELAY '00:00:01';
            SET @waited += 1;
        END
    END

    EXEC sys.sp_cdc_start_job @job_type = N'capture';
END
GO
