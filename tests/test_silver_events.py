"""Silver order_events: dedup inside a batch, MERGE across batches, idempotent re-runs."""

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

T0 = datetime(2026, 12, 14, 9, 0)


def bronze_row(row_id: int, event_id: str, event_type: str = "ORDER_CREATED", event_min: int = 0, sent_s: int = 0):
    """One bronze row. event_min = minutes after T0 on the replay clock; sent_s = seconds after T0 it arrived."""
    return {
        "row_id": row_id,
        "event_id": event_id,
        "order_id": "a" * 32,
        "event_type": event_type,
        "source_event_time": datetime(2017, 1, 3, 9, 0),
        "event_time": T0 + timedelta(minutes=event_min),
        "shipping_deadline": None,
        "inserted_at": T0 + timedelta(seconds=sent_s),
        "customer_state": "SP",
        "order_value": Decimal("10.00"),
        "_ingested_at": T0 + timedelta(minutes=1),
        "_source_file": "order_events_1.parquet",
    }


@pytest.fixture
def silver(spark, request):
    """A fresh, empty silver table per test, plus a helper that builds bronze-shaped batches."""
    from pyspark.sql.types import StringType, StructField, StructType, TimestampType

    from pipeline.schemas import LANDING_EVENTS
    from pipeline.silver import ensure_table

    schema = StructType(
        LANDING_EVENTS.fields
        + [StructField("_ingested_at", TimestampType()), StructField("_source_file", StringType())]
    )
    table = f"silver_{request.node.name}"
    spark.sql(f"DROP TABLE IF EXISTS {table}")
    ensure_table(spark, table, schema)

    def batch(*rows):
        return spark.createDataFrame([tuple(r[f.name] for f in schema) for r in rows], schema)

    return table, batch


def rows_by_event(spark, table):
    return {r["event_id"]: r for r in spark.table(table).collect()}


def test_duplicate_in_same_batch_keeps_first_arrival(spark, silver):
    from pipeline.silver import merge_new_events

    table, batch = silver
    merge_new_events(batch(bronze_row(2, "e1", sent_s=3), bronze_row(1, "e1", sent_s=1)), table)
    rows = rows_by_event(spark, table)
    assert list(rows) == ["e1"]
    assert rows["e1"]["row_id"] == 1  # the copy that arrived first


def test_duplicate_in_later_batch_is_ignored(spark, silver):
    from pipeline.silver import merge_new_events

    table, batch = silver
    merge_new_events(batch(bronze_row(1, "e1", sent_s=1)), table)
    merge_new_events(batch(bronze_row(2, "e1", sent_s=4), bronze_row(3, "e2", "PAYMENT_COMPLETED", 5, 5)), table)
    rows = rows_by_event(spark, table)
    assert sorted(rows) == ["e1", "e2"]
    assert rows["e1"]["row_id"] == 1  # the original was not overwritten by the later copy


def test_rerunning_the_same_batch_changes_nothing(spark, silver):
    from pipeline.silver import merge_new_events

    table, batch = silver
    same = batch(bronze_row(1, "e1"), bronze_row(2, "e2", "PAYMENT_COMPLETED", 5, 5))
    merge_new_events(same, table)
    before = sorted(map(tuple, spark.table(table).collect()))
    merge_new_events(same, table)
    assert sorted(map(tuple, spark.table(table).collect())) == before


def test_late_event_is_still_inserted(spark, silver):
    """Silver doesn't reorder or drop late events; it keeps their real event_time for order_state to use."""
    from pipeline.silver import merge_new_events

    table, batch = silver
    merge_new_events(batch(bronze_row(1, "e2", "SHIPPED", event_min=30, sent_s=30)), table)
    merge_new_events(batch(bronze_row(2, "e1", "PAYMENT_COMPLETED", event_min=5, sent_s=300)), table)
    rows = rows_by_event(spark, table)
    assert sorted(rows) == ["e1", "e2"]
    assert rows["e1"]["event_time"] == T0 + timedelta(minutes=5)
