-- One-off setup in Databricks (Free Edition for development, Azure Databricks in Phase 4).
-- Run in the SQL editor on a SQL warehouse. Safe to re-run.
--
-- Unity Catalog names are catalog.schema.object. `workspace` is the catalog Free Edition creates
-- for you. In Azure (Phase 4) a dedicated catalog can replace it; the notebooks take the catalog as a parameter.

-- Files: landing (Parquet from the exporter, later ADF) and checkpoints (streaming progress).
-- Volumes hold files, not tables.
CREATE SCHEMA IF NOT EXISTS workspace.order_monitoring;
CREATE VOLUME IF NOT EXISTS workspace.order_monitoring.landing;      -- /Volumes/workspace/order_monitoring/landing/order_events/
CREATE VOLUME IF NOT EXISTS workspace.order_monitoring.checkpoints;  -- one sub-folder per stream

-- Tables: one schema per medallion layer.
CREATE SCHEMA IF NOT EXISTS workspace.bronze COMMENT 'Raw events exactly as they arrived';
CREATE SCHEMA IF NOT EXISTS workspace.silver COMMENT 'Deduplicated events and per-order state';
CREATE SCHEMA IF NOT EXISTS workspace.gold COMMENT 'Stuck orders, SLA breaches and metrics';
