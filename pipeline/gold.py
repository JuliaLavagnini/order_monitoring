"""Gold tables built from silver.order_state.

stuck_orders is a snapshot "as of" a moment on the replay clock, rebuilt in full every run. It can't be
incremental like silver: an order becomes stuck when the clock passes its deadline, with no new event at
all, so there is nothing for a stream to react to. Rebuilding from order_state (one row per order) is cheap.

as_of is always passed in, never read from the wall clock, so the same data gives the same answer on any
day. That is what lets the end-to-end test compare a baseline and a faulted run.
"""

from datetime import datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def with_effective_deadline(order_state: DataFrame, fallback_replay: timedelta) -> DataFrame:
    """The seller's deadline if Olist has one, otherwise paid_at + fallback; and which one was used."""
    fallback = F.col("paid_at") + F.expr(f"make_dt_interval(0, 0, 0, {fallback_replay.total_seconds()})")
    return order_state.withColumn("deadline", F.coalesce(F.col("shipping_deadline"), fallback)).withColumn(
        "deadline_source",
        F.when(F.col("shipping_deadline").isNotNull(), "seller").when(F.col("paid_at").isNotNull(), "fallback"),
    )


def stuck_orders(
    order_state: DataFrame, as_of: datetime, fallback_replay: timedelta, compression_factor: float
) -> DataFrame:
    """Orders that, at as_of, were paid, not shipped (or delivered), and past their deadline.

    Point in time: events after as_of are treated as not having happened yet, so an order shipped after
    as_of still counts as stuck at as_of. With as_of = the latest event time, that's simply "now".
    """
    at = F.lit(as_of).cast("timestamp")

    def happened(col: str):
        return F.col(col).isNotNull() & (F.col(col) <= at)

    overdue_seconds = (F.expr("unix_micros(_as_of)") - F.expr("unix_micros(deadline)")) / 1_000_000
    return (
        with_effective_deadline(order_state, fallback_replay)
        .withColumn("_as_of", at)
        .filter(happened("paid_at") & ~happened("shipped_at") & ~happened("delivered_at") & (F.col("deadline") <= at))
        .select(
            "order_id",
            "customer_state",
            "order_value",
            "paid_at",
            "deadline",
            "deadline_source",
            F.col("_as_of").alias("as_of"),
            # How late it is, converted back to source time so it means something to a support agent.
            F.round(overdue_seconds * compression_factor / 3600, 1).alias("overdue_hours"),
        )
    )


def sla_breaches(
    order_state: DataFrame, as_of: datetime, fallback_replay: timedelta, compression_factor: float
) -> DataFrame:
    """Every order that missed its deadline, as of as_of, and how long it waited past it.

    open:   paid, not handed over, deadline passed. Exactly the rows of stuck_orders at the same as_of.
    closed: handed over (SHIPPED, or DELIVERED if SHIPPED is missing) after the deadline.
    waited_hours runs from the deadline to the hand-over, or to as_of while still open, in source hours.

    A closed breach doesn't need a payment event: the seller's deadline stands on its own, and an order
    that shipped late was late whatever the payment record says. A fallback deadline does need one.
    """
    at = F.lit(as_of).cast("timestamp")

    def happened(col: str):
        return F.col(col).isNotNull() & (F.col(col) <= at)

    handed_over = F.when(happened("shipped_at"), F.col("shipped_at")).when(
        happened("delivered_at"), F.col("delivered_at")
    )
    is_open = happened("paid_at") & F.col("handed_over_at").isNull() & (F.col("deadline") <= at)
    is_closed = F.col("handed_over_at") > F.col("deadline")  # NULL (no deadline / not handed over) -> not a breach
    waited_until = F.coalesce(F.col("handed_over_at"), F.col("_as_of"))
    waited_seconds = (F.unix_micros(waited_until) - F.unix_micros(F.col("deadline"))) / 1_000_000
    return (
        with_effective_deadline(order_state, fallback_replay)
        .withColumn("_as_of", at)
        .withColumn("handed_over_at", handed_over)
        .filter(is_open | is_closed)
        .select(
            "order_id",
            "customer_state",
            "order_value",
            "paid_at",
            "deadline",
            "deadline_source",
            "handed_over_at",
            F.when(F.col("handed_over_at").isNull(), "open").otherwise("closed").alias("breach_status"),
            F.round(waited_seconds * compression_factor / 3600, 1).alias("waited_hours"),
            F.col("_as_of").alias("as_of"),
        )
    )
