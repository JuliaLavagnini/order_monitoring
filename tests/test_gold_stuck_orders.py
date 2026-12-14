"""gold.stuck_orders: paid, not shipped, past the deadline, evaluated at a fixed moment (as_of)."""

from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from pipeline.config import load_sla_config

T0 = datetime(2026, 12, 14, 9, 0)
AS_OF = T0 + timedelta(minutes=60)
FALLBACK = timedelta(seconds=129.6)  # 6 days at x4000
FACTOR = 4000.0


def m(minutes: float | None) -> datetime | None:
    return None if minutes is None else T0 + timedelta(minutes=minutes)


def test_fallback_is_compressed_like_every_other_time(tmp_path):
    cfg_file = tmp_path / "config.toml"
    cfg_file.write_text("[replay]\ncompression_factor = 4000\n[sla]\nfallback_days = 6\n")
    cfg = load_sla_config(cfg_file)
    assert cfg.fallback_replay == FALLBACK


def test_repo_config_has_sla_settings():
    assert load_sla_config().fallback_source == timedelta(days=6)


@pytest.fixture
def stuck(spark):
    """Run stuck_orders on one order-state row per order and return {order_id: row} of stuck orders."""
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType, TimestampType

    from pipeline.gold import stuck_orders

    schema = StructType(
        [StructField("order_id", StringType())]
        + [StructField(c, TimestampType()) for c in ("paid_at", "shipped_at", "delivered_at", "shipping_deadline")]
        + [StructField("customer_state", StringType()), StructField("order_value", DecimalType(12, 2))]
    )

    def run(**orders):
        """orders: name=(paid, shipped, delivered, deadline) in minutes after T0, None = didn't happen."""
        rows = [(oid, *(m(x) for x in times), "SP", Decimal("10.00")) for oid, times in orders.items()]
        df = spark.createDataFrame(rows, schema)
        return {r["order_id"]: r for r in stuck_orders(df, AS_OF, FALLBACK, FACTOR).collect()}

    return run


def test_paid_not_shipped_past_deadline_is_stuck(stuck):
    r = stuck(late=(5, None, None, 30))["late"]
    assert r["deadline_source"] == "seller"
    assert r["deadline"] == m(30)
    assert r["as_of"] == AS_OF
    assert r["overdue_hours"] == pytest.approx(30 * 60 * FACTOR / 3600)  # 30 replay minutes = 2,000 source hours


def test_not_stuck(stuck):
    result = stuck(
        before_deadline=(5, None, None, 90),  # deadline still ahead at as_of
        shipped=(5, 20, None, 30),
        shipped_late=(5, 50, None, 30),  # missed the deadline but shipped: an SLA breach, not stuck
        not_paid=(None, None, None, 30),
        paid_after_as_of=(70, None, None, 75),
        delivered_without_shipment=(5, None, 40, 30),  # it arrived, whatever the missing event says
    )
    assert result == {}


def test_shipped_after_as_of_was_still_stuck_at_as_of(stuck):
    assert "o" in stuck(o=(5, 90, None, 30))


def test_deadline_exactly_at_as_of_counts_as_passed(stuck):
    assert "o" in stuck(o=(5, None, None, 60))


def test_order_without_deadline_uses_fallback_after_payment(stuck):
    paid = 5
    r = stuck(no_items=(paid, None, None, None))["no_items"]
    assert r["deadline_source"] == "fallback"
    assert r["deadline"] == m(paid) + FALLBACK


def test_fallback_deadline_not_yet_passed(stuck):
    assert stuck(no_items=(59, None, None, None)) == {}  # paid 1 minute before as_of, fallback is 129.6 s
