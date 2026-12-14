"""Unit tests for fault injection, on 200 synthetic Olist-shaped orders."""

import pandas as pd
import pytest

from replayer import events, faults
from replayer.config import FaultConfig

T = pd.Timestamp
REPLAY_START = T("2026-01-01")

RATES = FaultConfig(duplicate_rate=0.1, late_rate=0.1, missing_payment_rate=0.05, missing_shipment_rate=0.05)


def scheduled_fixture(n_orders: int = 200) -> pd.DataFrame:
    """Orders one hour apart. Every 10th order is paid but never shipped (only 2 events)."""
    rows = []
    for i in range(n_orders):
        start = T("2017-01-01") + pd.Timedelta(hours=i)
        stuck = i % 10 == 0
        rows.append(
            {
                "order_id": f"{i:032x}",
                "order_purchase_timestamp": start,
                "order_approved_at": start + pd.Timedelta(hours=1),
                "order_delivered_carrier_date": pd.NaT if stuck else start + pd.Timedelta(days=2),
                "order_delivered_customer_date": pd.NaT if stuck else start + pd.Timedelta(days=7),
            }
        )
    orders = pd.DataFrame(rows)
    attrs = pd.DataFrame(
        {
            "customer_state": "SP",
            "shipping_limit": orders["order_purchase_timestamp"] + pd.Timedelta(days=3),
            "order_value": 50.0,
        },
    ).set_index(orders["order_id"])
    return events.schedule(events.build_events(orders, attrs), REPLAY_START, factor=1000)


def by_type(manifest: faults.Manifest, fault_type: str) -> list[dict]:
    return [m for m in manifest if m["fault_type"] == fault_type]


def test_no_faults_sends_exactly_the_real_events():
    scheduled = scheduled_fixture()
    to_send, manifest = faults.inject(scheduled, FaultConfig(), seed=42)
    assert manifest == []
    assert len(to_send) == len(scheduled)
    assert (to_send["send_at"] == to_send["event_time"]).all()
    assert not to_send["is_injected_fault"].any()


def test_counts_follow_the_rates_and_no_order_gets_two_faults():
    _, manifest = faults.inject(scheduled_fixture(), RATES, seed=42)
    counts = pd.Series([m["fault_type"] for m in manifest]).value_counts()
    assert counts.to_dict() == {"DUPLICATE": 20, "LATE": 20, "MISSING_PAYMENT": 10, "MISSING_SHIPMENT": 10}
    order_ids = [m["order_id"] for m in manifest]
    assert len(order_ids) == len(set(order_ids))


def test_same_seed_same_faults_and_different_seed_different_faults():
    scheduled = scheduled_fixture()
    assert faults.inject(scheduled, RATES, seed=42)[1] == faults.inject(scheduled, RATES, seed=42)[1]
    assert faults.inject(scheduled, RATES, seed=42)[1] != faults.inject(scheduled, RATES, seed=7)[1]


def test_untouched_orders_are_identical_to_the_baseline():
    scheduled = scheduled_fixture()
    baseline, _ = faults.inject(scheduled, FaultConfig(), seed=42)
    faulted, manifest = faults.inject(scheduled, RATES, seed=42)
    faulted_orders = {m["order_id"] for m in manifest}
    cols = ["event_id", "event_type", "event_time", "send_at"]
    a = baseline[~baseline["order_id"].isin(faulted_orders)][cols].reset_index(drop=True)
    b = faulted[~faulted["order_id"].isin(faulted_orders)][cols].reset_index(drop=True)
    pd.testing.assert_frame_equal(a, b)


def test_duplicate_is_an_exact_copy_sent_shortly_after_the_original():
    to_send, manifest = faults.inject(scheduled_fixture(), RATES, seed=42)
    for m in by_type(manifest, "DUPLICATE"):
        copies = to_send[to_send["event_id"].astype(str) == m["events"][0]["event_id"]]
        assert len(copies) == 2
        original, dup = copies[~copies["is_injected_fault"]].iloc[0], copies[copies["is_injected_fault"]].iloc[0]
        assert dup["event_time"] == original["event_time"]  # same event, so same time
        assert pd.Timedelta(seconds=0.5) <= dup["send_at"] - original["send_at"] <= pd.Timedelta(seconds=5)


def test_late_event_keeps_its_time_but_arrives_after_the_orders_last_event():
    to_send, manifest = faults.inject(scheduled_fixture(), RATES, seed=42)
    for m in by_type(manifest, "LATE"):
        order = to_send[to_send["order_id"] == m["order_id"]]
        late = order[order["is_injected_fault"]].iloc[0]
        others = order[~order["is_injected_fault"]]
        assert late["event_time"] < order["event_time"].max()  # it was not the last event...
        assert late["send_at"] > others["send_at"].max()  # ...but it arrives after all of them


def test_missing_payment_drops_only_the_payment():
    to_send, manifest = faults.inject(scheduled_fixture(), RATES, seed=42)
    for m in by_type(manifest, "MISSING_PAYMENT"):
        types = set(to_send.loc[to_send["order_id"] == m["order_id"], "event_type"])
        assert types == {"ORDER_CREATED", "SHIPPED", "DELIVERED"}


def test_missing_shipment_leaves_a_paid_order_with_nothing_after_payment():
    to_send, manifest = faults.inject(scheduled_fixture(), RATES, seed=42)
    for m in by_type(manifest, "MISSING_SHIPMENT"):
        types = set(to_send.loc[to_send["order_id"] == m["order_id"], "event_type"])
        assert types == {"ORDER_CREATED", "PAYMENT_COMPLETED"}
        assert {e["event_type"] for e in m["events"]} == {"SHIPPED", "DELIVERED"}


def test_rows_are_in_send_order():
    to_send, _ = faults.inject(scheduled_fixture(), RATES, seed=42)
    assert to_send["send_at"].is_monotonic_increasing


def test_rate_higher_than_eligible_orders_fails_loudly():
    # Only 180 of the 200 orders were shipped, so 100% missing payment is impossible.
    with pytest.raises(ValueError, match="only 180 are eligible"):
        faults.inject(scheduled_fixture(), FaultConfig(missing_payment_rate=1.0), seed=42)
