-- Watermark control table for incremental export. Works on SQL Server 2022+ and Azure SQL Database.
-- Run against the order_monitoring database. Safe to re-run.
--
-- One row per export job. watermark = the highest inserted_at already exported. Each run exports
-- rows with inserted_at > watermark AND <= the new upper bound, then moves the watermark up.
-- The local exporter uses it now; ADF uses the same table in Phase 4.

IF OBJECT_ID(N'dbo.export_watermark', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.export_watermark (
        job_name    VARCHAR(100) NOT NULL,
        watermark   DATETIME2(6) NOT NULL,   -- microseconds, same as inserted_at, Python and Spark
        updated_at  DATETIME2(7) NOT NULL
            CONSTRAINT DF_export_watermark_updated_at DEFAULT SYSUTCDATETIME(),
        CONSTRAINT PK_export_watermark PRIMARY KEY CLUSTERED (job_name)
    );
END;
GO

-- Starting point for the order_events job: before any possible row, so the first run exports everything.
IF NOT EXISTS (SELECT 1 FROM dbo.export_watermark WHERE job_name = 'order_events')
    INSERT INTO dbo.export_watermark (job_name, watermark) VALUES ('order_events', '1900-01-01');
GO
