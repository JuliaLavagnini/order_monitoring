-- Local Docker SQL Server only. On Azure SQL Database the database is created in the portal
-- (or with Bicep/CLI), and CREATE DATABASE / USE behave differently, so the scripts after this
-- one never switch database themselves: run them with the connection pointed at order_monitoring.

IF DB_ID(N'order_monitoring') IS NULL
    CREATE DATABASE order_monitoring;
GO
