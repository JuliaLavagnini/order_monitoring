-- Stored procedures for the incremental export, called by Azure Data Factory (Phase 4).
-- Run against the order_monitoring database after 003. Safe to re-run (CREATE OR ALTER).
--
-- They hold the same logic as exporter/export.py, so the rules live in versioned SQL and the ADF
-- pipeline only wires the steps together:
--   1. usp_get_export_window   old watermark, new upper bound (settle window applied), file name
--   2. ADF Copy activity        rows with old < inserted_at <= new, into one Parquet file
--   3. usp_set_export_watermark move the watermark to new, only after the file is written
--
-- Watermarks are returned as text on purpose. ADF passes values between activities as strings,
-- and a datetime converted by ADF can lose digits. DATETIME2(6) -> text -> DATETIME2(6) in SQL keeps
-- all six fractional digits, so a boundary row is never skipped or exported twice.

CREATE OR ALTER PROCEDURE dbo.usp_get_export_window
    @job_name       VARCHAR(100),
    @settle_seconds INT
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @old DATETIME2(6) = (SELECT watermark FROM dbo.export_watermark WHERE job_name = @job_name);
    IF @old IS NULL
        THROW 50001, 'No watermark row for this job: run sql/003_create_export_watermark.sql', 1;

    -- Rows younger than the settle window are left for the next run, in case an older transaction
    -- is still about to commit a row with a smaller inserted_at.
    DECLARE @new DATETIME2(6) = (
        SELECT MAX(inserted_at)
        FROM dbo.order_events
        WHERE inserted_at <= DATEADD(SECOND, -@settle_seconds, SYSUTCDATETIME())
    );

    SELECT
        CONVERT(VARCHAR(30), @old, 121) AS old_watermark,   -- style 121: yyyy-mm-dd hh:mi:ss.ffffff
        CONVERT(VARCHAR(30), @new, 121) AS new_watermark,
        CASE WHEN @new > @old THEN 1 ELSE 0 END AS has_new_rows,
        -- Same name as the local exporter: order_events_YYYYMMDDTHHMMSSffffff.parquet
        'order_events_' + FORMAT(@new, 'yyyyMMdd\THHmmssffffff') + '.parquet' AS file_name;
END;
GO

CREATE OR ALTER PROCEDURE dbo.usp_set_export_watermark
    @job_name  VARCHAR(100),
    @watermark VARCHAR(30)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @new DATETIME2(6) = CONVERT(DATETIME2(6), @watermark, 121);

    -- Never move backwards: a re-run of an old pipeline run must not re-open rows already exported.
    UPDATE dbo.export_watermark
    SET watermark = @new, updated_at = SYSUTCDATETIME()
    WHERE job_name = @job_name AND watermark < @new;

    IF @@ROWCOUNT = 0 AND NOT EXISTS (SELECT 1 FROM dbo.export_watermark WHERE job_name = @job_name)
        THROW 50002, 'No watermark row for this job: run sql/003_create_export_watermark.sql', 1;
END;
GO
