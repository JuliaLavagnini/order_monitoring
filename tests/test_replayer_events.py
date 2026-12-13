"""Unit tests for the replayer's pure functions, on a few hand-made Olist-shaped orders."""

import pandas as pd

from replayer import events, olist

T = pd.Timestamp


def orders_fixture() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "order_id": ["a" * 32, "b" * 32, "c" * 32],
            "customer_id": ["cust_a", "cust_b", "cust_c"],
            "order_status": ["delivered", "invoiced", "delivered"],
            # a: normal, full lifecycle
            # b: paid, never shipped (real "stuck" shape)
            # c: handed to the carrier BEFORE approval (real out-of-order shape)
            "order_purchase_timestamp": [T("2017-01-01 10:00"), T("2017-01-02 10:00"), T("2017-01-03 10:00")],
            "order_approved_at": [T("2017-01-01 11:00"), T("2017-01-02 11:00"), T("2017-01-05 10:00")],
            "order_delivered_carrier_date": [T("2017-01-03 09:00"), pd.NaT, T("2017-01-04 10:00")],
            "order_delivered_customer_date": [T("2017-01-08 15:00"), pd.NaT, T("2017-01-09 10:00")],
        }
    )


def data_fixture() -> olist.OlistData:
    return olist.OlistData(
        orders=orders_fixture(),
        items=pd.DataFrame(
            {
                # a has two items with different deadlines; c has no items at all
                "order_id": ["a" * 32, "a" * 32, "b" * 32],
                "shipping_limit_date": [T("2017-01-07 00:00"), T("2017-01-05 00:00"), T("2017-01-08 00:00")],
            }
        ),
        payments=pd.DataFrame({"order_id": ["a" * 32, "a" * 32, "b" * 32], "payment_value": [10.10, 5.05, 20.0]}),
        customers=pd.DataFrame({"customer_id": ["cust_a", "cust_b", "cust_c"], "customer_state": ["SP", "RJ", "MG"]}),
    )


def build() -> pd.DataFrame:
    data = data_fixture()
    return events.build_events(data.orders, olist.order_attributes(data))


def test_order_attributes_uses_earliest_limit_and_sums_payments():
    attrs = olist.order_attributes(data_fixture())
    assert attrs.loc["a" * 32, "shipping_limit"] == T("2017-01-05 00:00")
    assert attrs.loc["a" * 32, "order_value"] == 15.15
    assert pd.isna(attrs.loc["c" * 32, "shipping_limit"])  # no items -> no deadline, pipeline uses the fallback
    assert pd.isna(attrs.loc["c" * 32, "order_value"])  # no payment rows -> NULL, not 0


def test_null_timestamp_means_no_event():
    built = build()
    assert sorted(built.loc[built["order_id"] == "b" * 32, "event_type"]) == ["ORDER_CREATED", "PAYMENT_COMPLETED"]
    assert len(built) == 4 + 2 + 4


def test_event_id_is_deterministic_and_unique_per_order_and_type():
    assert events.make_event_id("a" * 32, "SHIPPED") == events.make_event_id("a" * 32, "SHIPPED")
    assert events.make_event_id("a" * 32, "SHIPPED") != events.make_event_id("a" * 32, "DELIVERED")
    assert build()["event_id"].is_unique


def test_compress_scales_every_gap_by_the_same_factor():
    source_start, replay_start = T("2017-01-01"), T("2026-01-01")
    times = pd.Series([T("2017-01-01"), T("2017-01-01") + pd.Timedelta(days=4000)])
    out = events.compress(times, source_start, replay_start, factor=4000)
    assert out.iloc[0] == replay_start
    assert out.iloc[1] - out.iloc[0] == pd.Timedelta(days=1)


def test_schedule_sorts_by_event_time_and_keeps_out_of_order_source_data():
    scheduled = events.schedule(build(), replay_start=T("2026-01-01"), factor=1)
    assert scheduled["event_time"].is_monotonic_increasing
    c = scheduled[scheduled["order_id"] == "c" * 32]["event_type"].tolist()
    # The source says c reached the carrier before payment was approved. The replay must not "fix" that.
    assert c.index("SHIPPED") < c.index("PAYMENT_COMPLETED")


def test_schedule_compresses_the_deadline_with_the_events():
    scheduled = events.schedule(build(), replay_start=T("2026-01-01"), factor=2)
    a = scheduled[scheduled["order_id"] == "a" * 32].iloc[0]
    # deadline is 3 days 14 h after the first event (2017-01-01 10:00); halved -> 1 day 19 h
    assert a["shipping_deadline"] == T("2026-01-01") + pd.Timedelta(days=1, hours=19)


def test_ties_are_broken_by_business_order():
    built = build()
    same_time = built[built["order_id"] == "a" * 32].assign(source_event_time=T("2017-01-01 10:00"))
    scheduled = events.schedule(same_time, replay_start=T("2026-01-01"), factor=1)
    assert scheduled["event_type"].tolist() == ["ORDER_CREATED", "PAYMENT_COMPLETED", "SHIPPED", "DELIVERED"]


def test_sample_is_reproducible_and_ignores_input_order():
    ids = pd.Series([f"{i:032x}" for i in range(100)])
    first = events.sample_order_ids(ids, 10, seed=42)
    shuffled = events.sample_order_ids(ids.sample(frac=1, random_state=1), 10, seed=42)
    assert first.tolist() == shuffled.tolist()
    assert len(events.sample_order_ids(ids, 0, seed=42)) == 100
