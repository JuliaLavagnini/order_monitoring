"""The landing file contract: what the exporter (and later ADF) writes, and what bronze expects to read.

Declared explicitly instead of letting Spark infer it. A file that doesn't match fails loudly at bronze,
instead of a guessed type quietly changing what silver and gold compute.
Must stay in step with exporter/export.py SCHEMA.
"""

from pyspark.sql.types import (
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

LANDING_EVENTS = StructType(
    [
        StructField("row_id", LongType(), nullable=False),
        StructField("event_id", StringType(), nullable=False),
        StructField("order_id", StringType(), nullable=False),
        StructField("event_type", StringType(), nullable=False),
        StructField("source_event_time", TimestampType(), nullable=False),
        StructField("event_time", TimestampType(), nullable=False),
        StructField("shipping_deadline", TimestampType(), nullable=True),
        StructField("inserted_at", TimestampType(), nullable=False),
        StructField("customer_state", StringType(), nullable=True),
        StructField("order_value", DecimalType(12, 2), nullable=True),
    ]
)
