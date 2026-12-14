-- One-off setup in Databricks (Free Edition for development, Azure Databricks in Phase 4).
-- Run in the SQL editor on a SQL warehouse. Safe to re-run.
--
-- Unity Catalog names are catalog.schema.object. `workspace` is the catalog Free Edition creates
-- for you; order_monitoring is our schema; landing is a volume (a folder for files, not tables).

CREATE SCHEMA IF NOT EXISTS workspace.order_monitoring;

-- Parquet files from the exporter (and later ADF) are uploaded to /Volumes/workspace/order_monitoring/landing/order_events/
CREATE VOLUME IF NOT EXISTS workspace.order_monitoring.landing;
