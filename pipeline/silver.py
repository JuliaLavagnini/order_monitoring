"""Silver order_events: one row per event_id, however many times the source sent it.

Two steps per micro-batch:
1. Deduplicate inside the batch. MERGE refuses a source where two rows match the same target row,
   and a duplicate sent seconds after its original usually lands in the same batch.
2. MERGE into silver on event_id, inserting only events silver hasn't seen. A duplicate from an earlier
   batch matches and is ignored, and re-running a batch inserts nothing, so the write is idempotent.

Matched rows are left alone ("first arrival wins") because a duplicate here is an exact re-send.
If the source could send corrected versions of an event, this would need WHEN MATCHED UPDATE with a
version or timestamp check instead.
"""

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def first_arrival_per_event(df: DataFrame) -> DataFrame:
    """Keep one row per event_id: the one that reached SQL Server first (row_id breaks exact ties)."""
    first = Window.partitionBy("event_id").orderBy("inserted_at", "row_id")
    return df.withColumn("_rank", F.row_number().over(first)).filter("_rank = 1").drop("_rank")


def ensure_table(spark: SparkSession, table_name: str, schema: StructType) -> None:
    """Create the silver table if it doesn't exist (same columns as bronze)."""
    DeltaTable.createIfNotExists(spark).tableName(table_name).addColumns(schema).execute()


def merge_new_events(batch: DataFrame, table_name: str) -> None:
    """Insert events whose event_id isn't in the table yet; ignore the rest."""
    target = DeltaTable.forName(batch.sparkSession, table_name)
    (
        target.alias("t")
        .merge(first_arrival_per_event(batch).alias("s"), "t.event_id = s.event_id")
        .whenNotMatchedInsertAll()
        .execute()
    )
