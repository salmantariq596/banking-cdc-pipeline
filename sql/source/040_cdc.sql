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

-- A column added after CDC was enabled (risk_rating, ADR-0021) is not in the existing capture
-- instance: SQL Server never changes one. Add a second instance that includes it; Debezium switches
-- to it by itself. The old instance is kept for rollback and disabled later by hand (runbook).
-- One-off for this column: the next added column needs its own block with a new instance name
-- (dbo_CUSTOMERS_v3), after dbo_CUSTOMERS has been disabled (SQL Server allows two per table).
IF COL_LENGTH(N'dbo.CUSTOMERS', N'risk_rating') IS NOT NULL
   AND NOT EXISTS (
       SELECT 1
       FROM cdc.captured_columns AS cc
       JOIN cdc.change_tables AS ct ON ct.object_id = cc.object_id
       WHERE ct.source_object_id = OBJECT_ID(N'dbo.CUSTOMERS') AND cc.column_name = N'risk_rating'
   )
BEGIN
    IF (SELECT COUNT(*) FROM cdc.change_tables WHERE source_object_id = OBJECT_ID(N'dbo.CUSTOMERS')) >= 2
        THROW 50093, 'dbo.CUSTOMERS already has two capture instances; disable the oldest first (runbook).', 1;
    PRINT 'Adding capture instance dbo_CUSTOMERS_v2 with risk_rating';
    EXEC sys.sp_cdc_enable_table
        @source_schema = N'dbo',
        @source_name = N'CUSTOMERS',
        @capture_instance = N'dbo_CUSTOMERS_v2',
        @role_name = N'cdc_reader',
        @supports_net_changes = 0;
END
GO

-- Keep change rows for 7 days (value in minutes).
EXEC sys.sp_cdc_change_job @job_type = N'cleanup', @retention = 10080;
GO

-- Continuous log scanning for sub-second CDC latency. Job parameters only take effect when the
-- job starts. The decision to start is based on the job's state, not on the stored interval, so a
-- run that changed the interval but failed before the restart is completed by the next run.
DECLARE @job_id UNIQUEIDENTIFIER =
    (SELECT job_id FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture');
DECLARE @agent_running BIT = IIF(EXISTS (
    SELECT 1 FROM sys.dm_server_services
    WHERE servicename LIKE N'SQL Server Agent%' AND status_desc = N'Running'
), 1, 0);

IF @agent_running = 0
BEGIN
    -- Not fatal: the logins in 050 must still be created. CDC capture resumes when Agent starts.
    PRINT 'WARNING: SQL Server Agent is not running; CDC capture is stopped. Re-run make db-init once it is.';
END
ELSE
BEGIN
    IF EXISTS (
        SELECT 1 FROM msdb.dbo.cdc_jobs
        WHERE database_id = DB_ID() AND job_type = N'capture' AND pollinginterval <> 0
    )
    BEGIN
        PRINT 'Setting the capture job to scan continuously (pollinginterval = 0)';
        EXEC sys.sp_cdc_change_job @job_type = N'capture', @pollinginterval = 0;

        IF EXISTS (
            SELECT 1 FROM msdb.dbo.sysjobactivity
            WHERE job_id = @job_id
              AND session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
              AND start_execution_date IS NOT NULL AND stop_execution_date IS NULL
        )
        BEGIN
            EXEC sys.sp_cdc_stop_job @job_type = N'capture';
            -- sp_cdc_stop_job is asynchronous: wait for the job to stop.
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
            -- The next run starts the job once it has stopped (the interval is already 0).
            IF @waited >= 60
                THROW 50092, 'The CDC capture job did not stop within 60 s; re-run make db-init.', 1;
        END
    END

    -- Start the capture job whenever it is not running (first run, or a run that stopped it).
    IF NOT EXISTS (
        SELECT 1 FROM msdb.dbo.sysjobactivity
        WHERE job_id = @job_id
          AND session_id = (SELECT MAX(session_id) FROM msdb.dbo.syssessions)
          AND start_execution_date IS NOT NULL AND stop_execution_date IS NULL
    )
        EXEC sys.sp_cdc_start_job @job_type = N'capture';
END
GO
