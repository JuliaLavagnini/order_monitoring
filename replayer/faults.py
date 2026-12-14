"""Fault injection: duplicate, late and missing events on top of the scheduled real events.

Runs AFTER events.schedule(), so every real event keeps exactly the event_time it has in the baseline run.
The two times that matter here:
  event_time  when the event happened (replay clock). Faults never change it.
  send_at     when the replayer inserts the row. Equal to event_time, except for duplicates and late events.

Pure: DataFrame in, DataFrame and manifest out, no I/O.
"""

from typing import Any

import numpy as np
import pandas as pd

from replayer.config import FaultConfig
from replayer.events import EVENT_TYPE_RANK

DUPLICATE = "DUPLICATE"
LATE = "LATE"
MISSING_PAYMENT = "MISSING_PAYMENT"
MISSING_SHIPMENT = "MISSING_SHIPMENT"

# Fixed order of assignment, so the same seed always picks the same orders for the same fault.
FAULT_TYPES = [MISSING_PAYMENT, MISSING_SHIPMENT, LATE, DUPLICATE]

Manifest = list[dict[str, Any]]


def _order_profile(events: pd.DataFrame) -> pd.DataFrame:
    """Per order: which event types it has and how many events come before its last one."""
    last_time = events.groupby("order_id")["event_time"].transform("max")
    return pd.DataFrame(
        {
            "types": events.groupby("order_id")["event_type"].agg(frozenset),
            "n_before_last": (events["event_time"] < last_time).groupby(events["order_id"]).sum(),
        }
    )


def _eligible(fault: str, types: frozenset[str], n_before_last: int) -> bool:
    paid_and_shipped = {"PAYMENT_COMPLETED", "SHIPPED"} <= types
    if fault == MISSING_PAYMENT:
        return paid_and_shipped  # SHIPPED must arrive for "shipped without payment" to be visible
    if fault == MISSING_SHIPMENT:
        return paid_and_shipped  # must stay paid, so the order is expected to become stuck
    if fault == LATE:
        return n_before_last > 0  # needs a later event to arrive before it, or it isn't "late"
    return True  # DUPLICATE: any order


def _rate(cfg: FaultConfig, fault: str) -> float:
    return {
        DUPLICATE: cfg.duplicate_rate,
        LATE: cfg.late_rate,
        MISSING_PAYMENT: cfg.missing_payment_rate,
        MISSING_SHIPMENT: cfg.missing_shipment_rate,
    }[fault]


def _delay(rng: np.random.Generator, bounds: tuple[float, float]) -> pd.Timedelta:
    # Rounded to milliseconds: that's all DATETIME2(3) stores, and pandas refuses to put a
    # nanosecond-precise time into a microsecond column rather than silently losing precision.
    return pd.Timedelta(seconds=float(rng.uniform(*bounds))).round("ms")


def _event_entry(row: pd.Series, send_at: pd.Timestamp | None = None) -> dict[str, Any]:
    entry = {
        "event_id": str(row["event_id"]),
        "event_type": row["event_type"],
        "event_time": row["event_time"].isoformat(),
    }
    if send_at is not None:
        entry["send_at"] = send_at.isoformat()
    return entry


def inject(scheduled: pd.DataFrame, cfg: FaultConfig, seed: int) -> tuple[pd.DataFrame, Manifest]:
    """Return (rows to send, sorted by send_at) and the manifest of every injected fault."""
    rng = np.random.default_rng(seed)
    events = scheduled.assign(send_at=scheduled["event_time"], is_injected_fault=False, fault_type=None)

    # 1. Choose the orders. Shuffle once, then each fault type takes the next eligible orders that
    #    don't already have a fault, so no order gets two.
    profile = _order_profile(events)
    shuffled = rng.permutation(profile.index.sort_values())
    n_orders = len(profile)
    taken: set[str] = set()
    chosen: dict[str, list[str]] = {}
    for fault in FAULT_TYPES:
        target = round(_rate(cfg, fault) * n_orders)
        picks = [
            o
            for o in shuffled
            if o not in taken and _eligible(fault, profile.at[o, "types"], profile.at[o, "n_before_last"])
        ][:target]
        if len(picks) < target:
            raise ValueError(f"{fault}: wanted {target} orders but only {len(picks)} are eligible; lower the rate")
        chosen[fault] = picks
        taken.update(picks)

    manifest: Manifest = []
    drop_index: list[int] = []
    extra_rows: list[pd.Series] = []

    # 2. Missing payment: drop PAYMENT_COMPLETED. SHIPPED still arrives, with no payment before it.
    for order_id in chosen[MISSING_PAYMENT]:
        rows = events[(events["order_id"] == order_id) & (events["event_type"] == "PAYMENT_COMPLETED")]
        drop_index += rows.index.tolist()
        manifest.append(
            {
                "fault_type": MISSING_PAYMENT,
                "order_id": order_id,
                "events": [_event_entry(r) for _, r in rows.iterrows()],
            }
        )

    # 3. Missing shipment: drop SHIPPED and DELIVERED, so the order goes quiet after payment.
    #    DELIVERED goes too: a delivery with no shipment would be a different anomaly with a different
    #    expected result, and the test needs one expected effect per fault.
    for order_id in chosen[MISSING_SHIPMENT]:
        rows = events[(events["order_id"] == order_id) & events["event_type"].isin(["SHIPPED", "DELIVERED"])]
        drop_index += rows.index.tolist()
        manifest.append(
            {
                "fault_type": MISSING_SHIPMENT,
                "order_id": order_id,
                "events": [_event_entry(r) for _, r in rows.iterrows()],
            }
        )

    # 4. Late: hold back one event that isn't the order's last, and send it after the order's last event.
    #    event_time stays the same; only send_at moves.
    for order_id in chosen[LATE]:
        order_events = events[events["order_id"] == order_id]
        last_time = order_events["event_time"].max()
        candidates = order_events[order_events["event_time"] < last_time]
        idx = candidates.index[rng.integers(len(candidates))]
        send_at = last_time + _delay(rng, cfg.late_delay_seconds)
        events.loc[idx, ["send_at", "is_injected_fault", "fault_type"]] = [send_at, True, LATE]
        manifest.append({"fault_type": LATE, "order_id": order_id, "events": [_event_entry(events.loc[idx], send_at)]})

    # 5. Duplicate: re-send a copy of one event (same event_id, same content) shortly after the original.
    for order_id in chosen[DUPLICATE]:
        order_events = events[events["order_id"] == order_id]
        original = order_events.loc[order_events.index[rng.integers(len(order_events))]]
        send_at = original["send_at"] + _delay(rng, cfg.duplicate_delay_seconds)
        copy = original.copy()
        copy[["send_at", "is_injected_fault", "fault_type"]] = [send_at, True, DUPLICATE]
        extra_rows.append(copy)
        manifest.append({"fault_type": DUPLICATE, "order_id": order_id, "events": [_event_entry(copy, send_at)]})

    out = events.drop(index=drop_index)
    if extra_rows:
        out = pd.concat([out, pd.DataFrame(extra_rows)], ignore_index=True)
    # Concatenating the copies can widen the time columns to nanoseconds; put them back to the input's type.
    for col in ("send_at", "event_time"):
        out[col] = out[col].astype(scheduled["event_time"].dtype)

    # Send order: by send_at, ties broken the same way as events.schedule(), originals before copies.
    out = out.assign(_rank=out["event_type"].map(EVENT_TYPE_RANK), _copy=out["fault_type"].eq(DUPLICATE))
    out = out.sort_values(["send_at", "order_id", "_rank", "_copy"], ignore_index=True)
    return out.drop(columns=["_rank", "_copy"]), sorted(manifest, key=lambda m: (m["fault_type"], m["order_id"]))
