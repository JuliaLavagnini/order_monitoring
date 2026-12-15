# Databricks notebook source
# MAGIC %md
# MAGIC # Reset: empty the pipeline before loading a different replay
# MAGIC
# MAGIC Drops every bronze, silver and gold table, deletes the streaming checkpoints and the landing files.
# MAGIC Use it before loading a new replay (for example the clean full-dataset run after the faulted sample).
# MAGIC
# MAGIC All three have to go together. Dropping a table but keeping its checkpoint would make the stream think
# MAGIC it had already processed the files and load nothing. Keeping old landing files would mix two replays.
# MAGIC
# MAGIC Nothing happens unless the `confirm` widget says `reset`. Everything here can be rebuilt from the
# MAGIC replayer (same seed, same events), so nothing is lost for good, but it does take a full reload.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("confirm", "")  # type reset to run
catalog = dbutils.widgets.get("catalog")

tables = [
    f"{catalog}.bronze.order_events_raw",
    f"{catalog}.silver.order_events",
    f"{catalog}.silver.order_state",
    f"{catalog}.gold.stuck_orders",
    f"{catalog}.gold.sla_breaches",
    f"{catalog}.gold.order_anomalies",
    f"{catalog}.gold.order_metrics_15min",
]
folders = [
    f"/Volumes/{catalog}/order_monitoring/checkpoints/bronze_order_events_raw",
    f"/Volumes/{catalog}/order_monitoring/checkpoints/silver_order_events",
    f"/Volumes/{catalog}/order_monitoring/checkpoints/silver_order_state",
    f"/Volumes/{catalog}/order_monitoring/landing/order_events",
]

# The check is in the same cell as the deletes on purpose. A guard in an earlier cell only stops "Run all";
# running a later cell on its own would skip it.
if dbutils.widgets.get("confirm").strip() != "reset":
    # exit() replaces the cell's output, so the list goes in the exit message rather than in print().
    dbutils.notebook.exit("Nothing done (confirm is not 'reset'). This would delete: " + ", ".join(tables + folders))

for t in tables:
    spark.sql(f"DROP TABLE IF EXISTS {t}")
    print(f"dropped {t}")

for path in folders:
    try:
        dbutils.fs.rm(path, recurse=True)
        print(f"deleted {path}")
    except Exception as e:  # a folder that was never created is fine
        print(f"skipped {path}: {e}")

# The landing folder has to exist again before the next upload (bronze refuses to run without it).
dbutils.fs.mkdirs(f"/Volumes/{catalog}/order_monitoring/landing/order_events")
print("landing/order_events recreated, empty")
