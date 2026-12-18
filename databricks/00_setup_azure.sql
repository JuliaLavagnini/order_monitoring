-- One-off setup in Azure Databricks (Phase 4). Run in the SQL editor. Safe to re-run.
-- The Free Edition version is 00_setup.sql; the only real difference is the landing volume.
--
-- Before running: the storage credential and the external location for
-- abfss://landing@stordermonitoringjl.dfs.core.windows.net/ must exist (Catalog > External data),
-- and the line below must name this workspace's catalog (see Catalog Explorer).
USE CATALOG dbw_order_monitoring;

CREATE SCHEMA IF NOT EXISTS order_monitoring;

-- landing is an EXTERNAL volume: its files live in the ADLS Gen2 container ADF writes to, so
-- /Volumes/<catalog>/order_monitoring/landing/order_events is ADF's order_events folder and the
-- notebooks read it with the same path as in Free Edition. Dropping this volume never deletes the files.
CREATE EXTERNAL VOLUME IF NOT EXISTS order_monitoring.landing
LOCATION 'abfss://landing@stordermonitoringjl.dfs.core.windows.net/'
COMMENT 'Parquet files written by Azure Data Factory (pl_export_order_events)';

-- checkpoints stays a managed volume: only Databricks reads or writes it.
CREATE VOLUME IF NOT EXISTS order_monitoring.checkpoints;

CREATE SCHEMA IF NOT EXISTS bronze COMMENT 'Raw events exactly as they arrived';
CREATE SCHEMA IF NOT EXISTS silver COMMENT 'Deduplicated events and per-order state';
CREATE SCHEMA IF NOT EXISTS gold COMMENT 'Stuck orders, SLA breaches and metrics';
