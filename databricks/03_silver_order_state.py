# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: `silver.order_events` into `silver.order_state`, one row per order
# MAGIC
# MAGIC Streams the events added to silver since the last run. For each batch: find the orders that got new
# MAGIC events, rebuild those orders from **all** their events (ordered by `event_time`, not arrival), and MERGE.
# MAGIC A late event therefore corrects its order's state instead of being applied on top of it.
# MAGIC
# MAGIC Reading silver.order_events as a stream works because its MERGE only ever inserts rows (never rewrites
# MAGIC files), so Delta sees it as append-only.

# COMMAND ----------

import os
import sys

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from pipeline.order_state import build_order_state, refresh_order_state  # noqa: E402
from pipeline.silver import ensure_table  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")

events_table = f"{catalog}.silver.order_events"
state_table = f"{catalog}.silver.order_state"
checkpoint_path = f"/Volumes/{catalog}/order_monitoring/checkpoints/silver_order_state"

spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

ensure_table(spark, state_table, build_order_state(spark.table(events_table).limit(0)).schema)

query = (
    spark.readStream.table(events_table)
    .writeStream.foreachBatch(lambda batch, _batch_id: refresh_order_state(batch, events_table, state_table))
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start()
)
query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC One row per order, and the counts by status and flag. Run the notebook again: nothing changes.

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT COUNT(*)                                       AS orders,
               COUNT(DISTINCT order_id)                       AS distinct_orders,
               SUM(event_count)                               AS events,
               COUNT_IF(status = 'CREATED')                   AS created,
               COUNT_IF(status = 'PAID')                      AS paid_not_shipped,
               COUNT_IF(status = 'SHIPPED')                   AS shipped,
               COUNT_IF(status = 'DELIVERED')                 AS delivered,
               COUNT_IF(shipped_without_payment)              AS shipped_without_payment,
               COUNT_IF(delivered_without_shipment)           AS delivered_without_shipment,
               COUNT_IF(events_out_of_order)                  AS events_out_of_order,
               COUNT_IF(shipping_deadline IS NULL)            AS no_deadline
        FROM {state_table}
    """)
)
