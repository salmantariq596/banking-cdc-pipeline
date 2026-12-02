/*
  090_verify.sql: Task 2 verification. Prints PASS/FAIL lines and fails the run on any FAIL.
*/
SET NOCOUNT ON;
USE BankingDB;
GO

DECLARE @tracked INT = (
    SELECT COUNT(*) FROM sys.tables WHERE is_tracked_by_cdc = 1 AND SCHEMA_NAME(schema_id) = N'dbo'
);
DECLARE @procs INT = (
    SELECT COUNT(*) FROM sys.procedures WHERE SCHEMA_NAME(schema_id) = N'dbo' AND name LIKE N'sp[_]%'
);
DECLARE @capture_job INT = (
    SELECT COUNT(*) FROM msdb.dbo.cdc_jobs WHERE database_id = DB_ID() AND job_type = N'capture'
);

PRINT CONCAT(IIF(@tracked = 5, 'PASS', 'FAIL'), ': CDC-tracked tables = ', @tracked, ' (expected 5)');
PRINT CONCAT(IIF(@procs = 6, 'PASS', 'FAIL'), ': public procedures = ', @procs, ' (expected 6)');
PRINT CONCAT(IIF(@capture_job = 1, 'PASS', 'FAIL'), ': CDC capture job present = ', @capture_job);

IF @tracked <> 5 OR @procs <> 6 OR @capture_job <> 1
    THROW 50099, 'Source database verification failed.', 1;
GO
