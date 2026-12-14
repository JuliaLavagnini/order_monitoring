# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: `bronze.order_events_raw` into `silver.order_events`, one row per `event_id`
# MAGIC
# MAGIC Reads only the bronze rows added since the last run (bronze is append-only, so it can be read as a stream),
# MAGIC and for each micro-batch: deduplicate inside the batch, then `MERGE` on `event_id` inserting only new events.
# MAGIC
# MAGIC Why MERGE and not `dropDuplicatesWithinWatermark`: the watermark version only remembers event_ids for a
# MAGIC limited time window, so a duplicate arriving after the window gets through. MERGE checks the whole table,
# MAGIC however late the duplicate is, and re-running a batch inserts nothing.
# MAGIC The cost is a join against silver on every batch, which is fine at this size.

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from pipeline.silver import ensure_table, merge_new_events  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

source_table = f"{catalog}.bronze.order_events_raw"
target_table = f"{catalog}.silver.order_events"
checkpoint_path = f"/Volumes/{catalog}/order_monitoring/checkpoints/silver_order_events"

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

bronze = spark.readStream.table(source_table)
ensure_table(spark, target_table, bronze.schema)  # same columns as bronze

query = (
    bronze.writeStream.foreachBatch(lambda batch, _batch_id: merge_new_events(batch, target_table))
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC With the faulted 5,000-order file: bronze 19,720 rows and 19,620 distinct event_ids, so silver should have
# MAGIC 19,620 rows with no event_id twice. That equals the clean baseline (19,770 events) minus the 150 events the
# MAGIC replayer dropped. Run the notebook again: nothing changes.

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT (SELECT COUNT(*) FROM {source_table})                 AS bronze_rows,
               (SELECT COUNT(DISTINCT event_id) FROM {source_table}) AS bronze_distinct_event_ids,
               COUNT(*)                                              AS silver_rows,
               COUNT(DISTINCT event_id)                              AS silver_distinct_event_ids
        FROM {target_table}
    """)
)
