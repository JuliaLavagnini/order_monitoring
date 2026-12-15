"""gold.order_anomalies: one row per order and problem, built from order_state."""

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

T0 = datetime(2026, 12, 14, 9, 0)
AS_OF = T0 + timedelta(minutes=60)
FALLBACK = timedelta(seconds=129.6)
FACTOR = 4000.0
STAGES = ("ORDER_CREATED", "PAYMENT_COMPLETED", "SHIPPED", "DELIVERED")


@pytest.fixture
def anomalies(spark):
    """name=(created, paid, shipped, delivered, deadline) in minutes after T0 (None = no event)
    -> {(order_id, anomaly_type)} found by order_anomalies, via the real build_order_state."""
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

    from pipeline.gold import order_anomalies
    from pipeline.order_state import build_order_state

    schema = StructType(
        [StructField(c, StringType()) for c in ("event_id", "order_id", "event_type")]
        + [StructField(c, TimestampType()) for c in ("event_time", "shipping_deadline")]
        + [StructField("customer_state", StringType()), StructField("order_value", DecimalType(12, 2))]
    )

    def run(**orders):
        rows = [
            (f"{oid}-{stage}", oid, stage, T0 + timedelta(minutes=t), deadline, "SP", Decimal("10.00"))
            for oid, (*times, dl) in orders.items()
            for stage, t in zip(STAGES, times, strict=True)
            if t is not None
            for deadline in [None if dl is None else T0 + timedelta(minutes=dl)]
        ]
        state = build_order_state(spark.createDataFrame(rows, schema))
        return {(r["order_id"], r["anomaly_type"]) for r in order_anomalies(state, AS_OF, FALLBACK, FACTOR).collect()}

    return run


def test_clean_orders_have_no_anomalies(anomalies):
    assert anomalies(delivered=(0, 5, 20, 40, 30), deadline_ahead=(0, 5, None, None, 90)) == set()


def test_each_anomaly_type(anomalies):
    assert anomalies(
        stuck=(0, 5, None, None, 30),
        no_payment=(0, None, 20, 40, 30),
        no_shipment=(0, 5, None, 40, 30),
        out_of_order=(0, 10, 5, 40, 30),  # carrier date before approval
    ) == {
        ("stuck", "stuck"),
        ("no_payment", "shipped_without_payment"),
        ("no_shipment", "delivered_without_shipment"),
        ("out_of_order", "events_out_of_order"),
    }


def test_an_order_with_two_problems_appears_twice(anomalies):
    # Paid before it was created, then never shipped: out of order and stuck.
    assert anomalies(o=(10, 5, None, None, 30)) == {("o", "stuck"), ("o", "events_out_of_order")}


def test_stuck_uses_the_fallback_deadline_like_stuck_orders(anomalies):
    assert anomalies(no_items=(0, 5, None, None, None)) == {("no_items", "stuck")}  # 5 min + 129.6 s < 60 min


def test_stuck_is_point_in_time_like_stuck_orders(anomalies):
    found = anomalies(a=(0, 5, None, None, 30), b=(0, 5, None, None, 90), c=(0, 5, 70, None, 30))
    assert {o for o, t in found if t == "stuck"} == {"a", "c"}  # c ships after as_of: still stuck at as_of
