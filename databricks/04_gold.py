# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: stuck orders, SLA breaches, anomalies and 15-minute metrics
# MAGIC
# MAGIC `stuck_orders`: paid orders not shipped by their deadline. `sla_breaches`: every missed deadline, open
# MAGIC (the same orders as stuck_orders) or closed (handed over late), with how long it waited. `order_anomalies`:
# MAGIC one row per order and problem (stuck, shipped without payment, delivered without shipment, events out of order).
# MAGIC The pipeline can't tell injected faults from real problems, so on a faulted run this table holds both.
# MAGIC `order_metrics_15min`: one row per 15 replay minutes (about 42 days of Olist time at x4000) with order
# MAGIC counts, the backlog at the end of the window, the late rate of the orders paid in it and p95
# MAGIC payment-to-shipment time. `source_window_start` and `source_window_end` give each window's bounds on the
# MAGIC Olist clock, for charts a support team can read.
# MAGIC
# MAGIC All four are snapshots as of one moment on the replay clock (`as_of`), rebuilt in full and overwritten
# MAGIC every run.
# MAGIC They are computed in one notebook so they always share the same `as_of` and agree with each other.
# MAGIC Overwriting is idempotent, and it has to be a full rebuild: an order becomes stuck when the clock passes
# MAGIC its deadline, without any new event arriving.
# MAGIC
# MAGIC `as_of` defaults to the latest `event_time` in silver, i.e. how far the replay has got. In a paced replay
# MAGIC that is roughly now. Set the widget to a fixed time (e.g. `2026-12-14T12:00:00`) to see the past.

# COMMAND ----------

import os
import sys
from datetime import datetime

from pyspark.sql import functions as F

repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from pipeline.config import load_metrics_window, load_sla_config  # noqa: E402
from pipeline.gold import (  # noqa: E402
    order_anomalies,
    order_metrics,
    sla_breaches,
    stuck_orders,
    with_source_windows,
)

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("as_of", "")  # empty = latest event_time in silver
catalog = dbutils.widgets.get("catalog")

events_table = f"{catalog}.silver.order_events"
state_table = f"{catalog}.silver.order_state"
stuck_table = f"{catalog}.gold.stuck_orders"
breaches_table = f"{catalog}.gold.sla_breaches"
anomalies_table = f"{catalog}.gold.order_anomalies"
metrics_table = f"{catalog}.gold.order_metrics_15min"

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

state = spark.table(state_table)
for build, table in (
    (stuck_orders, stuck_table),
    (sla_breaches, breaches_table),
    (order_anomalies, anomalies_table),
):
    (
        build(state, as_of, sla.fallback_replay, sla.compression_factor)
        .write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(table)
    )

(
    with_source_windows(
        order_metrics(state, as_of, load_metrics_window(), sla.fallback_replay, sla.compression_factor),
        spark.table(events_table),
        sla.compression_factor,
    )
    .write.mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(metrics_table)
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
        FROM {stuck_table}
    """)
)

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT breach_status,
               COUNT(*)                                AS breaches,
               ROUND(PERCENTILE(waited_hours, 0.5), 1) AS median_waited_hours,
               ROUND(PERCENTILE(waited_hours, 0.95), 1) AS p95_waited_hours,
               MAX(waited_hours)                       AS max_waited_hours
        FROM {breaches_table}
        GROUP BY breach_status
        ORDER BY breach_status
    """)
)

# COMMAND ----------

# Consistency check: the open breaches must be exactly the stuck orders.
mismatch = spark.sql(f"""
    (SELECT order_id FROM {breaches_table} WHERE breach_status = 'open' EXCEPT SELECT order_id FROM {stuck_table})
    UNION ALL
    (SELECT order_id FROM {stuck_table} EXCEPT SELECT order_id FROM {breaches_table} WHERE breach_status = 'open')
""").count()
assert mismatch == 0, f"{mismatch} orders differ between open breaches and stuck_orders"

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT anomaly_type, COUNT(*) AS orders
        FROM {anomalies_table}
        GROUP BY anomaly_type
        ORDER BY anomaly_type
    """)
)

# COMMAND ----------

# Consistency check: the "stuck" anomalies must be exactly the stuck orders.
mismatch = spark.sql(f"""
    (SELECT order_id FROM {anomalies_table} WHERE anomaly_type = 'stuck' EXCEPT SELECT order_id FROM {stuck_table})
    UNION ALL
    (SELECT order_id FROM {stuck_table} EXCEPT SELECT order_id FROM {anomalies_table} WHERE anomaly_type = 'stuck')
""").count()
assert mismatch == 0, f"{mismatch} orders differ between stuck anomalies and stuck_orders"

# COMMAND ----------

display(spark.table(metrics_table).orderBy("window_start"))

# COMMAND ----------

# Consistency check: the last window's snapshot is taken at as_of, so its stuck count is gold.stuck_orders.
last_stuck = spark.table(metrics_table).orderBy(F.col("window_start").desc()).first()["stuck"]
stuck_now = spark.table(stuck_table).count()
assert last_stuck == stuck_now, f"last window says {last_stuck} stuck, stuck_orders has {stuck_now}"

# COMMAND ----------

# Consistency check: paid_late uses the sla_breaches rule, so over all windows it is the breaches with a payment.
paid_late_total = spark.table(metrics_table).agg(F.sum("paid_late")).first()[0]
paid_breaches = spark.table(breaches_table).filter(F.col("paid_at").isNotNull()).count()
assert paid_late_total == paid_breaches, f"paid_late adds up to {paid_late_total}, sla_breaches has {paid_breaches}"
