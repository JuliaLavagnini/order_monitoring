"""Turns Olist orders into order events and places them on the compressed replay clock.

Everything here is pure (DataFrames in, DataFrames out, no I/O), so it can be unit tested.
"""

import uuid

import pandas as pd

from replayer.olist import EVENT_TIMESTAMP_COLS

EVENT_TYPE_BY_COLUMN = dict(
    zip(EVENT_TIMESTAMP_COLS, ["ORDER_CREATED", "PAYMENT_COMPLETED", "SHIPPED", "DELIVERED"], strict=True)
)

# Business order of the event types. Only used to break ties between events with the same
# timestamp, so the replay order is deterministic. It never "fixes" out-of-order source data.
EVENT_TYPE_RANK = {event_type: rank for rank, event_type in enumerate(EVENT_TYPE_BY_COLUMN.values())}

# Fixed namespace for UUID5. Changing it would change every event_id, so it must never change.
EVENT_ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://github.com/JuliaLavagnini/order_monitoring/order-events")


def make_event_id(order_id: str, event_type: str) -> uuid.UUID:
    """Same order and event type always give the same ID, in every run. A duplicate re-uses it."""
    return uuid.uuid5(EVENT_ID_NAMESPACE, f"{order_id}:{event_type}")


def sample_order_ids(order_ids: pd.Series, n: int, seed: int) -> pd.Series:
    """n orders chosen at random but reproducibly. n <= 0 or n >= total means all orders.

    Sorting first means the result depends only on the seed and the set of IDs, not on row order in the CSV.
    """
    ids = order_ids.sort_values(ignore_index=True)
    if n <= 0 or n >= len(ids):
        return ids
    return ids.sample(n=n, random_state=seed).sort_values(ignore_index=True)


def build_events(orders: pd.DataFrame, attributes: pd.DataFrame) -> pd.DataFrame:
    """One event per non-null event timestamp. A null timestamp means the event never happened."""
    long = orders.melt(
        id_vars="order_id",
        value_vars=EVENT_TIMESTAMP_COLS,
        var_name="source_column",
        value_name="source_event_time",
    ).dropna(subset=["source_event_time"])

    long["event_type"] = long["source_column"].map(EVENT_TYPE_BY_COLUMN)
    long["event_id"] = [make_event_id(o, t) for o, t in zip(long["order_id"], long["event_type"], strict=True)]

    events = long.drop(columns="source_column").join(attributes, on="order_id", how="left")
    return events[
        [
            "event_id",
            "order_id",
            "event_type",
            "source_event_time",
            "shipping_limit",
            "customer_state",
            "order_value",
        ]
    ]


def compress(times: pd.Series, source_start: pd.Timestamp, replay_start: pd.Timestamp, factor: float) -> pd.Series:
    """Map source time to replay time: replay_start + (t - source_start) / factor.

    The same function is used for event times and shipping deadlines, so every gap (including the SLA)
    shrinks by the same factor and an order that was late in 2017 is late by the same proportion in the replay.
    """
    if factor <= 0:
        raise ValueError("compression factor must be positive")
    return (replay_start + (times - source_start) / factor).dt.round("ms")  # DATETIME2(3) holds milliseconds


def schedule(events: pd.DataFrame, replay_start: pd.Timestamp, factor: float) -> pd.DataFrame:
    """Add event_time and shipping_deadline on the replay clock and sort into replay order."""
    source_start = events["source_event_time"].min()  # the first event of the replay lands on replay_start
    scheduled = events.assign(
        event_time=compress(events["source_event_time"], source_start, replay_start, factor),
        shipping_deadline=compress(events["shipping_limit"], source_start, replay_start, factor),
        _type_rank=events["event_type"].map(EVENT_TYPE_RANK),
    )
    scheduled = scheduled.sort_values(["event_time", "order_id", "_type_rank"], ignore_index=True)
    return scheduled.drop(columns=["shipping_limit", "_type_rank"])
