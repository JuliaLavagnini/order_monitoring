"""Silver order_state: one row per order, built from that order's events in silver.order_events.

State comes from event_time (when it happened), never from arrival order (inserted_at), so a late event
lands in its right place. Incremental refresh: each batch finds the orders that got new events and rebuilds
those orders from *all* their events, then MERGEs the result. Rebuilding the whole order instead of patching
the row is what makes late events safe: the result is the same whatever order the events arrived in.

Status is the furthest stage the order reached. Olist has orders whose carrier date is before the approval
date; such an order is SHIPPED, and the odd timestamps are flagged in events_out_of_order instead.

The SLA deadline is carried as it arrived (NULL for orders without items). The fallback deadline and the
"stuck" decision belong in gold, because they depend on the time you ask.
"""

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F


def _time_of(event_type: str) -> Column:
    return F.min(F.when(F.col("event_type") == event_type, F.col("event_time")))


def _before(later: Column, *earlier: Column) -> Column:
    """True if `later` happened before any earlier stage. Missing stages are ignored, never True."""
    latest_earlier = earlier[0] if len(earlier) == 1 else F.greatest(*earlier)  # greatest skips nulls
    return F.coalesce(later < latest_earlier, F.lit(False))


def build_order_state(events: DataFrame) -> DataFrame:
    """One row per order_id from deduplicated events (silver.order_events)."""
    per_order = events.groupBy("order_id").agg(
        _time_of("ORDER_CREATED").alias("created_at"),
        _time_of("PAYMENT_COMPLETED").alias("paid_at"),
        _time_of("SHIPPED").alias("shipped_at"),
        _time_of("DELIVERED").alias("delivered_at"),
        # Same value on every event of an order; max() is just a deterministic way to pick it.
        F.max("shipping_deadline").alias("shipping_deadline"),
        F.max("customer_state").alias("customer_state"),
        F.max("order_value").alias("order_value"),
        F.count("*").alias("event_count"),
        F.max("event_time").alias("last_event_time"),
    )
    created, paid, shipped, delivered = (F.col(c) for c in ("created_at", "paid_at", "shipped_at", "delivered_at"))
    return per_order.select(
        "order_id",
        F.when(delivered.isNotNull(), "DELIVERED")
        .when(shipped.isNotNull(), "SHIPPED")
        .when(paid.isNotNull(), "PAID")
        .otherwise("CREATED")
        .alias("status"),
        "created_at",
        "paid_at",
        "shipped_at",
        "delivered_at",
        "shipping_deadline",
        "customer_state",
        "order_value",
        "event_count",
        "last_event_time",
        # Sequence anomalies. Injected missing-payment faults show up as shipped_without_payment.
        (shipped.isNotNull() & paid.isNull()).alias("shipped_without_payment"),
        (delivered.isNotNull() & shipped.isNull()).alias("delivered_without_shipment"),
        (_before(paid, created) | _before(shipped, created, paid) | _before(delivered, created, paid, shipped)).alias(
            "events_out_of_order"
        ),
    )


def refresh_order_state(new_events: DataFrame, events_table: str, state_table: str) -> None:
    """Rebuild the orders touched by new_events from all their events in events_table, and upsert them."""
    spark = new_events.sparkSession
    touched = new_events.select("order_id").distinct()
    all_their_events = spark.table(events_table).join(touched, "order_id", "left_semi")
    (
        DeltaTable.forName(spark, state_table)
        .alias("t")
        .merge(build_order_state(all_their_events).alias("s"), "t.order_id = s.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
