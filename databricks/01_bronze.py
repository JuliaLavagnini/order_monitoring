# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze: landing Parquet files into `bronze.order_events_raw`
# MAGIC
# MAGIC Auto Loader picks up every **new** file in the landing folder, exactly once, and appends its rows
# MAGIC unchanged plus `_ingested_at` and `_source_file`.
# MAGIC
# MAGIC `trigger(availableNow=True)`: process everything that is new, then stop. Run on a schedule this gives
# MAGIC near real-time (minutes), not continuous streaming, because Free Edition is serverless only.
# MAGIC
# MAGIC Re-running is safe: the checkpoint remembers which files were already loaded, so nothing is loaded twice.

# COMMAND ----------

import os
import sys

# Make the repo's packages importable. In a Git folder the notebook runs with its own folder as the
# working directory, so the repo root is one level up.
repo_root = os.path.abspath(os.path.join(os.getcwd(), ".."))
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

from pipeline.bronze import with_ingest_metadata  # noqa: E402
from pipeline.schemas import LANDING_EVENTS  # noqa: E402

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")  # Free Edition's catalog; a parameter so Azure can use another one
catalog = dbutils.widgets.get("catalog")

landing_path = f"/Volumes/{catalog}/order_monitoring/landing/order_events"
checkpoint_path = f"/Volumes/{catalog}/order_monitoring/checkpoints/bronze_order_events_raw"
target_table = f"{catalog}.bronze.order_events_raw"

# All source timestamps are UTC; make Spark display and compute them in UTC too.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Auto Loader treats a missing folder like an empty one and loads 0 rows without complaining.
# A missing folder is a setup mistake (wrong path, file uploaded elsewhere), so fail loudly instead.
# An empty folder is fine: it just means nothing new has arrived.
try:
    dbutils.fs.ls(landing_path)
except Exception as e:
    raise FileNotFoundError(f"Landing folder {landing_path} does not exist. Upload files there first.") from e

# COMMAND ----------

raw = (
    spark.readStream.format("cloudFiles")  # Auto Loader
    .option("cloudFiles.format", "parquet")
    .schema(LANDING_EVENTS)  # explicit contract, no inference
    .load(landing_path)
)

query = (
    with_ingest_metadata(raw)
    .writeStream.option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(target_table)
)
query.awaitTermination()  # returns once every new file has been loaded

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks
# MAGIC After the first run with the faulted 5,000-order file, expect 19,720 rows and one source file.
# MAGIC Run the notebook again: the counts must not change.

# COMMAND ----------

display(
    spark.sql(f"""
        SELECT _source_file,
               COUNT(*)                 AS rows,
               COUNT(DISTINCT event_id) AS distinct_event_ids,
               MIN(inserted_at)         AS first_inserted,
               MAX(inserted_at)         AS last_inserted,
               MAX(_ingested_at)        AS ingested_at
        FROM {target_table}
        GROUP BY _source_file
        ORDER BY _source_file
    """)
)
