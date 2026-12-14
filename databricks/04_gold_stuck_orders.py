# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: `gold.stuck_orders`, paid orders not shipped by their deadline
# MAGIC
# MAGIC A snapshot as of one moment on the replay clock (`as_of`), rebuilt in full and overwritten every run.
# MAGIC Overwriting is idempotent, and it has to be a full rebuild: an order becomes stuck when the clock passes
# MAGIC its deadline, without any new event arriving.
# MAGIC
# MAGIC `as_of` defaults to the latest `event_time` in silver, i.e. how far the replay has got. In a paced replay
# MAGIC that is roughly now. Set the widget to a fixed time (e.g. `2026-12-14T12:00:00`) to see the past.

# COMMAND ----------

import os
import sys
from datetime import datetime

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from pipeline.config import load_sla_config  # noqa: E402
from pipeline.gold import stuck_orders  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("as_of", "")  # empty = latest event_time in silver
catalog = dbutils.widgets.get("catalog")

events_table = f"{catalog}.silver.order_events"
state_table = f"{catalog}.silver.order_state"
target_table = f"{catalog}.gold.stuck_orders"

spark.conf.set("spark.sql.session.timeZone", "UTC")

sla = load_sla_config()  # config.toml from the Git folder: same file the replayer uses
as_of_text = dbutils.widgets.get("as_of").strip()
as_of = (
    datetime.fromisoformat(as_of_text)
    if as_of_text
    else spark.table(events_table).agg({"event_time": "max"}).first()[0]
)
print(f"as_of = {as_of}  fallback = {sla.fallback_replay.total_seconds()} replay seconds")

# COMMAND ----------

(
    stuck_orders(spark.table(state_table), as_of, sla.fallback_replay, sla.compression_factor)
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT COUNT(*)                                 AS stuck_orders,
               COUNT_IF(deadline_source = 'seller')     AS seller_deadline,
               COUNT_IF(deadline_source = 'fallback')   AS fallback_deadline,
               MIN(as_of)                               AS as_of,
               ROUND(PERCENTILE(overdue_hours, 0.5), 1) AS median_overdue_hours,
               MAX(overdue_hours)                       AS max_overdue_hours
        FROM {target_table}
    """)
)
