"""gold.order_metrics_15min: flow counts, backlog at each window end, late rate of each window's paid orders."""

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

T0 = datetime(2026, 12, 14, 9, 0)  # on a 15-minute boundary
AS_OF = T0 + timedelta(minutes=40)  # inside the third window, so that one is unfinished
WINDOW = timedelta(minutes=15)
FALLBACK = timedelta(seconds=129.6)
FACTOR = 4000.0
STAGES = ("ORDER_CREATED", "PAYMENT_COMPLETED", "SHIPPED", "DELIVERED")

# name=(created, paid, shipped, delivered, deadline) in minutes after T0, None = no event / no deadline
ORDERS = {
    "a": (0, 5, 20, 35, 30),  # normal order, ships in window 2 after 15 replay minutes
    "b": (0, 2, None, None, 10),  # stuck from minute 10 onwards
    "c": (0, 25, 18, None, 30),  # shipped before it was paid (Olist anomaly)
    "d": (0, 38, 42, None, 50),  # ships after as_of: not counted, still waiting at as_of
}


def m(minutes: float) -> datetime:
    return T0 + timedelta(minutes=minutes)


@pytest.fixture
def state(spark):
    """order_state for name=(created, paid, shipped, delivered, deadline), via the real build_order_state."""
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

    from pipeline.order_state import build_order_state

    schema = StructType(
        [StructField(c, StringType()) for c in ("event_id", "order_id", "event_type")]
        + [StructField(c, TimestampType()) for c in ("event_time", "shipping_deadline")]
        + [StructField("customer_state", StringType()), StructField("order_value", DecimalType(12, 2))]
    )

    def build(orders: dict):
        rows = [
            (f"{oid}-{stage}", oid, stage, m(t), None if dl is None else m(dl), "SP", Decimal("10.00"))
            for oid, (*times, dl) in orders.items()
            for stage, t in zip(STAGES, times, strict=True)
            if t is not None
        ]
        return build_order_state(spark.createDataFrame(rows, schema))

    return build


def metrics(order_state, as_of: datetime = AS_OF) -> list:
    from pipeline.gold import order_metrics

    return order_metrics(order_state, as_of, WINDOW, FALLBACK, FACTOR).collect()


def test_windows_run_from_the_first_order_to_as_of(state):
    rows = metrics(state(ORDERS))
    assert [(r["window_start"], r["window_end"]) for r in rows] == [(m(0), m(15)), (m(15), m(30)), (m(30), m(45))]
    assert [r["snapshot_at"] for r in rows] == [m(15), m(30), AS_OF]  # the last window is measured at as_of


def test_empty_windows_are_still_reported(state):
    rows = metrics(state({"a": ORDERS["a"]}), as_of=m(70))
    assert len(rows) == 5
    assert rows[3]["orders_created"] == 0 and rows[3]["awaiting_shipment"] == 0
    assert rows[3]["pct_paid_late"] is None  # nothing paid: no percentage rather than 0


def test_flow_counts_use_half_open_windows_and_ignore_events_after_as_of(state):
    rows = metrics(state(ORDERS))
    flows = [(r["orders_created"], r["orders_paid"], r["orders_shipped"], r["orders_delivered"]) for r in rows]
    # d is paid at 38 (window 3) but ships at 42, after as_of, so window 3 has no shipment.
    assert flows == [(4, 2, 0, 0), (0, 1, 2, 0), (0, 1, 0, 1)]


def test_event_exactly_on_a_boundary_belongs_to_the_next_window(state):
    rows = metrics(state({"e": (0, 15, None, None, None)}))
    assert [r["orders_paid"] for r in rows] == [0, 1, 0]


def test_backlog_is_a_snapshot_at_each_window_end(state):
    rows = metrics(state(ORDERS))
    snapshots = [(r["awaiting_shipment"], r["stuck"]) for r in rows]
    # end of window 1 (15): a and b waiting, only b past its deadline
    # end of window 2 (30): a and c have shipped, b still stuck
    # as_of (40): b stuck, d paid at 38 and waiting, its deadline (50) not reached
    assert snapshots == [(2, 1), (1, 1), (2, 1)]


def test_last_window_stuck_equals_stuck_orders(state):
    from pipeline.gold import stuck_orders

    order_state = state(ORDERS)
    assert metrics(order_state)[-1]["stuck"] == stuck_orders(order_state, AS_OF, FALLBACK, FACTOR).count()


def test_p95_pay_to_ship_skips_shipments_timestamped_before_payment(state):
    rows = metrics(state(ORDERS))
    # Window 2 ships a (paid 5, shipped 20: 15 replay minutes = 1,000 source hours) and c (shipped before paid).
    assert [r["p95_pay_to_ship_hours"] for r in rows] == [None, round(15 * 60 * FACTOR / 3600, 1), None]


def test_late_rate_is_for_the_orders_paid_in_the_window(state):
    rows = metrics(state(ORDERS))
    rates = [(r["orders_paid"], r["paid_late"], r["paid_decided"], r["pct_paid_late"]) for r in rows]
    # window 1: a (on time) and b (still waiting, deadline passed: late)
    # window 2: c handed over at 18, before its deadline at 30: on time
    # window 3: d not shipped by as_of but its deadline (50) is still ahead: outcome unknown, left out
    assert rates == [(2, 1, 2, 50.0), (1, 0, 1, 0.0), (1, 0, 0, None)]


def test_shipped_late_counts_and_undecided_orders_are_left_out_of_the_rate(state):
    rows = metrics(state({"late": (0, 5, 20, None, 10), "can_still_make_it": (0, 6, None, None, 60)}))
    first = rows[0]
    assert (first["orders_paid"], first["paid_late"], first["paid_decided"], first["pct_paid_late"]) == (2, 1, 1, 100.0)


def test_source_windows_map_back_to_the_olist_clock_used_by_the_replayer(spark, state):
    """Events built with the replayer's own compress(), so this checks both sides agree on the mapping."""
    import pandas as pd

    from pipeline.gold import with_source_windows
    from replayer.events import compress

    source = pd.Series(pd.to_datetime(["2016-09-04 21:15:19", "2016-10-20 08:00:00", "2017-01-05 12:30:45"]))
    replay = compress(source, source.min(), pd.Timestamp(T0), FACTOR)
    events = spark.createDataFrame(
        [(r.to_pydatetime(), s.to_pydatetime()) for r, s in zip(replay, source, strict=True)],
        "event_time timestamp, source_event_time timestamp",
    )

    rows = with_source_windows(spark.createDataFrame(metrics(state(ORDERS))), events, FACTOR).collect()
    one_window = timedelta(minutes=15) * FACTOR  # 41 days 16 hours of Olist time
    start = datetime(2016, 9, 4, 21, 15, 19)
    assert [(r["source_window_start"], r["source_window_end"]) for r in rows] == [
        (start + i * one_window, start + (i + 1) * one_window) for i in range(3)
    ]


def test_source_windows_give_the_same_answer_whichever_event_is_the_anchor(spark, state):
    """Only the earliest event is used, but any event on the same linear clock must agree to the second."""
    from pipeline.gold import with_source_windows

    source_start = datetime(2017, 3, 1, 10, 0, 0)

    def event_at(replay_minutes: float):
        return (m(replay_minutes), source_start + timedelta(minutes=replay_minutes) * FACTOR)

    windows = spark.createDataFrame(metrics(state(ORDERS)))
    schema = "event_time timestamp, source_event_time timestamp"
    from_first = with_source_windows(windows, spark.createDataFrame([event_at(0)], schema), FACTOR).collect()
    from_later = with_source_windows(windows, spark.createDataFrame([event_at(37.5)], schema), FACTOR).collect()
    assert [r["source_window_start"] for r in from_first] == [r["source_window_start"] for r in from_later]
    assert from_first[0]["source_window_start"] == source_start


def test_paid_late_adds_up_to_the_breaches_of_paid_orders(state):
    """Same rule as gold.sla_breaches, so over all windows the late orders are the breaches that have a payment."""
    from pyspark.sql import functions as F

    from pipeline.gold import sla_breaches

    order_state = state({**ORDERS, "late": (0, 5, 20, None, 10), "unpaid_late": (0, None, 20, None, 10)})
    breaches = sla_breaches(order_state, AS_OF, FALLBACK, FACTOR).filter(F.col("paid_at").isNotNull()).count()
    assert sum(r["paid_late"] for r in metrics(order_state)) == breaches == 2
