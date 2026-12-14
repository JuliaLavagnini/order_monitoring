"""gold.sla_breaches: every missed deadline, open (still stuck) or closed (handed over late)."""

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

T0 = datetime(2026, 12, 14, 9, 0)
AS_OF = T0 + timedelta(minutes=60)
FALLBACK = timedelta(seconds=129.6)
FACTOR = 4000.0


def m(minutes: float | None) -> datetime | None:
    return None if minutes is None else T0 + timedelta(minutes=minutes)


@pytest.fixture
def state(spark):
    """Build an order_state DataFrame from name=(paid, shipped, delivered, deadline) in minutes after T0."""
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

    schema = StructType(
        [StructField("order_id", StringType())]
        + [StructField(c, TimestampType()) for c in ("paid_at", "shipped_at", "delivered_at", "shipping_deadline")]
        + [StructField("customer_state", StringType()), StructField("order_value", DecimalType(12, 2))]
    )

    def build(**orders):
        rows = [(oid, *(m(x) for x in times), "SP", Decimal("10.00")) for oid, times in orders.items()]
        return spark.createDataFrame(rows, schema)

    return build


def breaches(df) -> dict:
    from pipeline.gold import sla_breaches

    return {r["order_id"]: r for r in sla_breaches(df, AS_OF, FALLBACK, FACTOR).collect()}


def test_shipped_late_is_a_closed_breach(state):
    r = breaches(state(o=(5, 40, None, 30)))["o"]
    assert r["breach_status"] == "closed"
    assert r["handed_over_at"] == m(40)
    assert r["waited_hours"] == round(10 * 60 * FACTOR / 3600, 1)  # 10 replay minutes late, stored to 1 decimal


def test_still_waiting_is_an_open_breach_measured_to_as_of(state):
    r = breaches(state(o=(5, None, None, 30)))["o"]
    assert r["breach_status"] == "open"
    assert r["handed_over_at"] is None
    assert r["waited_hours"] == pytest.approx(30 * 60 * FACTOR / 3600)


def test_shipped_after_as_of_is_still_open_at_as_of(state):
    assert breaches(state(o=(5, 90, None, 30)))["o"]["breach_status"] == "open"


def test_late_shipment_without_payment_event_still_counts(state):
    """The seller's deadline doesn't depend on the payment record."""
    assert breaches(state(o=(None, 40, None, 30)))["o"]["breach_status"] == "closed"


def test_delivery_counts_as_hand_over_when_shipped_is_missing(state):
    r = breaches(state(o=(5, None, 45, 30)))["o"]
    assert (r["breach_status"], r["handed_over_at"]) == ("closed", m(45))


def test_not_breaches(state):
    assert (
        breaches(
            state(
                on_time=(5, 20, 50, 30),
                deadline_ahead=(5, None, None, 90),
                unpaid_not_shipped=(None, None, None, 30),  # never paid: nothing to ship yet
                no_deadline_no_payment=(None, 40, None, None),
            )
        )
        == {}
    )


def test_fallback_deadline_is_used_for_orders_without_items(state):
    r = breaches(state(o=(5, 10, None, None)))["o"]  # fallback = paid + 129.6 s, shipped 5 minutes after
    assert (r["deadline_source"], r["breach_status"]) == ("fallback", "closed")


def test_open_breaches_are_exactly_the_stuck_orders(state):
    from pipeline.gold import stuck_orders

    df = state(
        a=(5, None, None, 30),
        b=(5, 40, None, 30),
        c=(5, 90, None, 30),
        d=(None, None, None, 30),
        e=(5, None, 45, 30),
        f=(50, None, None, None),
        g=(59, None, None, None),
    )
    open_ids = {k for k, r in breaches(df).items() if r["breach_status"] == "open"}
    assert open_ids == {r["order_id"] for r in stuck_orders(df, AS_OF, FALLBACK, FACTOR).collect()} == {"a", "c", "f"}
