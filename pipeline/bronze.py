"""Bronze: exactly what arrived, plus where and when it arrived. No cleaning, no dedup, nothing dropped.

Duplicates and late events are kept here on purpose: bronze is the record of what the source sent,
which is what lets us prove later that silver removed the right rows.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def with_ingest_metadata(df: DataFrame) -> DataFrame:
    """Add _ingested_at (when bronze read the row) and _source_file (which landing file it came from).

    _metadata is a hidden column every file-based source provides (Spark 3.3+, Auto Loader included).
    """
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.col("_metadata.file_path")
    )
