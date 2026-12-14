"""Silver order_state: state from event_time, sequence flags, and late events correcting the state."""

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

T0 = datetime(2026, 12, 14, 9, 0)
DEADLINE = T0 + timedelta(hours=2)
A, B = "a" * 32, "b" * 32


def ev(order_id: str, event_type: str, minute: int) -> tuple:
    """A deduplicated event as silver.order_events holds it (only the columns order_state reads)."""
    return (order_id, event_type, T0 + timedelta(minutes=minute), DEADLINE, "SP", Decimal("10.00"))


@pytest.fixture
def events_df(spark):
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

    schema = StructType(
        [
            StructField("order_id", StringType()),
            StructField("event_type", StringType()),
            StructField("event_time", TimestampType()),
            StructField("shipping_deadline", TimestampType()),
            StructField("customer_state", StringType()),
            StructField("order_value", DecimalType(12, 2)),
        ]
    )
    return lambda *rows: spark.createDataFrame(list(rows), schema)


def state_of(df, order_id=A):
    from pipeline.order_state import build_order_state

    return {r["order_id"]: r for r in build_order_state(df).collect()}[order_id]


def test_complete_order_in_order(events_df):
    s = state_of(
        events_df(
            ev(A, "ORDER_CREATED", 0), ev(A, "PAYMENT_COMPLETED", 5), ev(A, "SHIPPED", 30), ev(A, "DELIVERED", 90)
        )
    )
    assert s["status"] == "DELIVERED"
    assert (s["paid_at"], s["shipped_at"]) == (T0 + timedelta(minutes=5), T0 + timedelta(minutes=30))
    assert s["event_count"] == 4
    assert s["last_event_time"] == T0 + timedelta(minutes=90)
    assert s["shipping_deadline"] == DEADLINE
    assert not (s["shipped_without_payment"] or s["delivered_without_shipment"] or s["events_out_of_order"])


def test_paid_not_shipped_has_no_flags(events_df):
    """The stuck candidate: nothing wrong with its sequence, gold decides whether the deadline has passed."""
    s = state_of(events_df(ev(A, "ORDER_CREATED", 0), ev(A, "PAYMENT_COMPLETED", 5)))
    assert s["status"] == "PAID"
    assert s["shipped_at"] is None
    assert not (s["shipped_without_payment"] or s["events_out_of_order"])


def test_shipped_without_payment(events_df):
    s = state_of(events_df(ev(A, "ORDER_CREATED", 0), ev(A, "SHIPPED", 30)))
    assert s["status"] == "SHIPPED"
    assert s["shipped_without_payment"]


def test_delivered_without_shipment(events_df):
    s = state_of(events_df(ev(A, "ORDER_CREATED", 0), ev(A, "PAYMENT_COMPLETED", 5), ev(A, "DELIVERED", 90)))
    assert s["status"] == "DELIVERED"
    assert s["delivered_without_shipment"]


def test_carrier_date_before_approval_is_shipped_and_flagged(events_df):
    """Real Olist pattern (1,359 orders): status follows the furthest stage, the timestamps get a flag."""
    s = state_of(events_df(ev(A, "ORDER_CREATED", 0), ev(A, "SHIPPED", 10), ev(A, "PAYMENT_COMPLETED", 20)))
    assert s["status"] == "SHIPPED"
    assert s["events_out_of_order"]
    assert not s["shipped_without_payment"]


def test_orders_are_independent(events_df):
    df = events_df(ev(A, "ORDER_CREATED", 0), ev(B, "ORDER_CREATED", 1), ev(B, "PAYMENT_COMPLETED", 2))
    assert (state_of(df, A)["status"], state_of(df, B)["status"]) == ("CREATED", "PAID")


@pytest.fixture
def tables(spark, events_df, request):
    """Empty events and state tables for the incremental refresh tests."""
    from pipeline.order_state import build_order_state
    from pipeline.silver import ensure_table

    events_table, state_table = f"events_{request.node.name}", f"state_{request.node.name}"
    for t in (events_table, state_table):
        spark.sql(f"DROP TABLE IF EXISTS {t}")
    empty = events_df()
    ensure_table(spark, events_table, empty.schema)
    ensure_table(spark, state_table, build_order_state(empty).schema)

    def arrive(*rows):
        """Append a batch to the events table, then refresh state for it, like one pipeline run."""
        from pipeline.order_state import refresh_order_state

        batch = events_df(*rows)
        batch.write.format("delta").mode("append").saveAsTable(events_table)
        refresh_order_state(batch, events_table, state_table)

    def rerun(*rows):
        """Refresh state for a batch again without adding its events: a retried pipeline run."""
        from pipeline.order_state import refresh_order_state

        refresh_order_state(events_df(*rows), events_table, state_table)

    def state():
        return {r["order_id"]: r for r in spark.table(state_table).collect()}

    return arrive, rerun, state


def test_late_payment_corrects_the_state(tables):
    """SHIPPED arrives first, the payment turns up in a later batch: the order ends as if nothing was late."""
    arrive, _, state = tables
    arrive(ev(A, "ORDER_CREATED", 0), ev(A, "SHIPPED", 30))
    assert state()[A]["shipped_without_payment"]

    arrive(ev(A, "PAYMENT_COMPLETED", 5))
    s = state()[A]
    assert s["paid_at"] == T0 + timedelta(minutes=5)
    assert not s["shipped_without_payment"]
    assert not s["events_out_of_order"]  # it arrived late, but it happened in the right order
    assert s["event_count"] == 3


def test_refresh_only_touches_orders_in_the_batch_and_is_repeatable(tables):
    arrive, rerun, state = tables
    arrive(ev(A, "ORDER_CREATED", 0), ev(B, "ORDER_CREATED", 1))
    arrive(ev(B, "PAYMENT_COMPLETED", 2))
    first = state()
    assert (first[A]["status"], first[B]["status"]) == ("CREATED", "PAID")

    rerun(ev(B, "PAYMENT_COMPLETED", 2))
    assert state() == first
