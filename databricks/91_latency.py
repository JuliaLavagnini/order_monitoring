# Databricks notebook source
# MAGIC %md
# MAGIC # Latency: how long a row takes from Azure SQL to gold
# MAGIC
# MAGIC Run once, after a measurement session (paced replay + ADF schedule trigger + the job's file arrival trigger).
# MAGIC Every timestamp used here is already recorded by the pipeline, so measuring adds nothing to it:
# MAGIC
# MAGIC | Moment | Where it comes from |
# MAGIC |---|---|
# MAGIC | row inserted | `inserted_at` (SYSUTCDATETIME() in Azure SQL, copied through by ADF) |
# MAGIC | file landed | the landing file's modification time (when ADF finished writing it) |
# MAGIC | row in bronze | `_ingested_at` (current_timestamp() of the bronze micro-batch) |
# MAGIC | row visible in gold | first commit to `gold.stuck_orders` at or after the row's `_ingested_at` |
# MAGIC
# MAGIC Stages: export wait (ADF schedule wait + 5 s settle + copy), file to bronze (trigger detection + job
# MAGIC start-up + bronze), bronze to gold (silver, order_state, gold), and end to end.
# MAGIC All times are UTC.

# COMMAND ----------

from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "workspace")
catalog = dbutils.widgets.get("catalog")
spark.conf.set("spark.sql.session.timeZone", "UTC")

landing_path = f"/Volumes/{catalog}/order_monitoring/landing/order_events"

# COMMAND ----------

# When each landing file was written. modificationTime is epoch milliseconds.
files = spark.createDataFrame(
    [(f.name, f.modificationTime) for f in dbutils.fs.ls(landing_path) if f.name.endswith(".parquet")],
    "file_name STRING, modified_ms LONG",
).select("file_name", (F.col("modified_ms") / 1000).cast("timestamp").alias("file_landed_at"))

# Every gold rebuild, from Delta history. stuck_orders is the table support reads, and the first one
# 04_gold writes, so its commit is when a stuck order becomes visible.
gold_commits = spark.sql(f"DESCRIBE HISTORY {catalog}.gold.stuck_orders").select(F.col("timestamp").alias("gold_at"))

rows = spark.table(f"{catalog}.bronze.order_events_raw").select(
    "row_id",  # unique per row; without it, rows sharing an inserted_at would collapse into one below
    F.regexp_extract("_source_file", r"[^/]+$", 0).alias("file_name"),
    "inserted_at",
    "_ingested_at",
)

# For each row, the first gold commit at or after it reached bronze. History is a handful of rows, so the
# range join is cheap.
timed = (
    rows.join(files, "file_name", "left")
    .join(gold_commits, F.col("gold_at") >= F.col("_ingested_at"), "left")
    .groupBy("row_id", "file_name", "inserted_at", "file_landed_at", "_ingested_at")
    .agg(F.min("gold_at").alias("gold_at"))
)


def seconds(later: str, earlier: str):
    return (F.unix_micros(F.col(later)) - F.unix_micros(F.col(earlier))) / 1_000_000


stages = timed.select(
    "file_name",
    seconds("file_landed_at", "inserted_at").alias("export_wait_s"),
    seconds("_ingested_at", "file_landed_at").alias("file_to_bronze_s"),
    seconds("gold_at", "_ingested_at").alias("bronze_to_gold_s"),
    seconds("gold_at", "inserted_at").alias("end_to_end_s"),
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Per file
# MAGIC One row per ADF copy. A gap in `gold_at` means the job had not finished when this ran.

# COMMAND ----------

display(
    timed.groupBy("file_name")
    .agg(
        F.count("*").alias("rows"),
        F.min("inserted_at").alias("first_inserted"),
        F.max("inserted_at").alias("last_inserted"),
        F.first("file_landed_at").alias("file_landed_at"),
        F.max("_ingested_at").alias("in_bronze_at"),
        F.max("gold_at").alias("in_gold_at"),
    )
    .orderBy("file_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Per row, in seconds
# MAGIC Rows whose file is missing or whose gold commit hasn't happened yet are left out and counted.

# COMMAND ----------

complete = stages.dropna()
print(f"rows measured: {complete.count():,} of {stages.count():,}")

summary = complete.select(
    *[
        F.expr(f"percentile({c}, array(0.5, 0.95))").alias(c)
        for c in ["export_wait_s", "file_to_bronze_s", "bronze_to_gold_s", "end_to_end_s"]
    ],
    *[F.max(c).alias(f"max_{c}") for c in ["end_to_end_s"]],
    F.min("end_to_end_s").alias("min_end_to_end_s"),
)
display(
    summary.select(
        *[
            F.struct(
                F.round(F.col(c)[0], 1).alias("p50"),
                F.round(F.col(c)[1], 1).alias("p95"),
            ).alias(c)
            for c in ["export_wait_s", "file_to_bronze_s", "bronze_to_gold_s", "end_to_end_s"]
        ],
        F.round("min_end_to_end_s", 1).alias("min_end_to_end_s"),
        F.round("max_end_to_end_s", 1).alias("max_end_to_end_s"),
    )
)

# Sanity check: no stage can be negative. A negative value would mean clocks or time zones disagree.
negative = complete.filter(
    (F.col("export_wait_s") < 0) | (F.col("file_to_bronze_s") < 0) | (F.col("bronze_to_gold_s") < 0)
).count()
print(f"rows with a negative stage: {negative}")
