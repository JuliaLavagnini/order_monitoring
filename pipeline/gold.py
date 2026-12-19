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


ANOMALY_FLAGS = ("shipped_without_payment", "delivered_without_shipment", "events_out_of_order")


def order_anomalies(
    order_state: DataFrame, as_of: datetime, fallback_replay: timedelta, compression_factor: float
) -> DataFrame:
    """One row per (order, anomaly): stuck at as_of, plus the three flags from order_state.

    Long format so an order with two problems appears twice and a count per anomaly_type is a plain GROUP BY.
    The pipeline can't tell a real anomaly from an injected fault (it never reads is_injected_fault), so this
    table holds both. The "real anomalies" number comes from running it on the baseline replay, where there
    are no faults; the end-to-end test proves the faulted run adds exactly the injected ones.

    Only "stuck" is point in time. The flags are as order_state recorded them from every event loaded, which
    is the same thing when as_of is the latest event time (the default in the notebook).
    """
    stuck = stuck_orders(order_state, as_of, fallback_replay, compression_factor).select(
        "order_id", F.lit("stuck").alias("anomaly_type")
    )
    flagged = [
        order_state.filter(F.col(flag)).select("order_id", F.lit(flag).alias("anomaly_type")) for flag in ANOMALY_FLAGS
    ]
    found = stuck
    for f in flagged:
        found = found.unionByName(f)
    return found.join(order_state, "order_id").select(
        "order_id",
        "anomaly_type",
        "status",
        "customer_state",
        "order_value",
        "last_event_time",
        F.lit(as_of).cast("timestamp").alias("as_of"),
    )


def order_metrics(
    order_state: DataFrame,
    as_of: datetime,
    window: timedelta,
    fallback_replay: timedelta,
    compression_factor: float,
) -> DataFrame:
    """One row per fixed window on the replay clock, from the first order up to as_of.

    Flow counts: orders created, paid, shipped and delivered with that event inside [window_start, window_end).
    Backlog at the window's end (at as_of for the last, unfinished window): paid orders still waiting to be
    handed over, and how many of them were past their deadline (stuck). The last window's backlog is taken
    at as_of, so its stuck count equals gold.stuck_orders. No percentage of the backlog: orders that never
    ship stay stuck for good, so it only climbs and says nothing about the window itself.
    Late rate for the orders PAID in the window, judged at as_of: paid_late counts those that missed their
    deadline (handed over after it, or still waiting with it passed; the same rule as gold.sla_breaches).
    pct_paid_late divides by the orders whose outcome is known at as_of (handed over, or deadline passed),
    (paid_decided), so recent orders that can still make it don't make the rate look better than it is.
    Keeping both counts lets Power BI work out the rate over several windows.
    p95_pay_to_ship_hours: for orders shipped in the window, payment to shipment in source hours. Orders
    shipped before they were paid (an Olist anomaly, see events_out_of_order) are left out: a negative
    wait isn't a wait.

    Built from order_state, not from events, so duplicates and late events can't change it.
    Every order is compared with every window (a cross join). Fine here: a full replay has about
    20 windows and 100k orders. With thousands of windows it would need a different approach.
    """
    at = F.lit(as_of).cast("timestamp")
    size = int(window.total_seconds())

    def floor_to_window(ts):
        return (F.floor(F.unix_seconds(ts) / size) * size).cast("bigint")

    # Window starts aligned to multiples of the width since the epoch, the same as F.window() would use.
    windows = (
        order_state.agg(F.min("created_at").alias("_first"))
        .select(
            F.explode(
                F.sequence(floor_to_window(F.coalesce("_first", at)), floor_to_window(at), F.lit(size).cast("bigint"))
            ).alias("_start_s")
        )
        .select(
            F.timestamp_seconds("_start_s").alias("window_start"),
            F.timestamp_seconds(F.col("_start_s") + size).alias("window_end"),
        )
    )

    snap = F.least(F.col("window_end"), at)  # the moment the snapshot columns describe

    def in_window(col: str):
        return (F.col(col) >= F.col("window_start")) & (F.col(col) < F.col("window_end")) & (F.col(col) <= at)

    def by_snap(col: str):
        return F.col(col).isNotNull() & (F.col(col) <= snap)

    def count_if(cond):
        return F.sum(F.when(cond, 1).otherwise(0))

    waiting = by_snap("paid_at") & ~by_snap("shipped_at") & ~by_snap("delivered_at")
    stuck = waiting & (F.col("deadline") <= snap)
    paid_here = in_window("paid_at")
    handed_over = F.when(F.col("shipped_at") <= at, F.col("shipped_at")).when(
        F.col("delivered_at") <= at, F.col("delivered_at")
    )
    deadline_passed = F.col("deadline") <= at
    late = paid_here & ((handed_over > F.col("deadline")) | (handed_over.isNull() & deadline_passed))
    decided = paid_here & (handed_over.isNotNull() | deadline_passed)
    pay_to_ship_seconds = (F.unix_micros(F.col("shipped_at")) - F.unix_micros(F.col("paid_at"))) / 1_000_000
    pay_to_ship_hours = F.when(
        in_window("shipped_at") & (pay_to_ship_seconds >= 0), pay_to_ship_seconds * compression_factor / 3600
    )  # NULL otherwise, and percentile() skips NULLs

    return (
        windows.crossJoin(with_effective_deadline(order_state, fallback_replay))
        .groupBy("window_start", "window_end")
        .agg(
            count_if(in_window("created_at")).alias("orders_created"),
            count_if(in_window("paid_at")).alias("orders_paid"),
            count_if(in_window("shipped_at")).alias("orders_shipped"),
            count_if(in_window("delivered_at")).alias("orders_delivered"),
            count_if(waiting).alias("awaiting_shipment"),
            count_if(stuck).alias("stuck"),
            count_if(late).alias("paid_late"),
            count_if(decided).alias("paid_decided"),
            F.round(F.percentile(pay_to_ship_hours, 0.95), 1).alias("p95_pay_to_ship_hours"),
        )
        .withColumn(
            "pct_paid_late",
            F.when(F.col("paid_decided") > 0, F.round(100 * F.col("paid_late") / F.col("paid_decided"), 1)),
        )
        .withColumn("snapshot_at", F.least(F.col("window_end"), at))
        .withColumn("as_of", at)
        .orderBy("window_start")
    )


def with_source_windows(metrics: DataFrame, events: DataFrame, compression_factor: float) -> DataFrame:
    """Add source_window_start and source_window_end: each window's bounds on the Olist clock.

    Window bounds are replay-clock times, which mean nothing to a support team ("09:15" covers about
    42 days of Olist orders). The replayer compresses linearly, source = anchor_source + (replay -
    anchor_replay) * factor, so any one event with both times is enough to map back. The earliest
    event is used: the replayer puts it exactly on the replay start, so for a full replay the first
    window maps back without rounding error. For any other event the error is at most 2 source
    seconds (event_time is stored to the millisecond, times 4000), hence rounding to the second.

    Done in Spark with a cross join to the one anchor row, not by collecting the anchor into Python,
    so session time zones can't shift it.
    """
    anchor = (
        events.orderBy("event_time")
        .limit(1)
        .select(
            F.unix_micros("event_time").alias("_replay_us"),
            F.unix_micros("source_event_time").alias("_source_us"),
        )
    )

    def to_source(col: str):
        source_us = F.col("_source_us") + (F.unix_micros(F.col(col)) - F.col("_replay_us")) * F.lit(compression_factor)
        return F.timestamp_seconds(F.round(source_us / 1_000_000).cast("bigint"))

    return (
        metrics.crossJoin(anchor)
        .withColumn("source_window_start", to_source("window_start"))
        .withColumn("source_window_end", to_source("window_end"))
        .drop("_replay_us", "_source_us")
        .orderBy("window_start")
    )
