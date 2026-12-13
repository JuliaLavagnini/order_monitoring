"""Command line entry point.

    python -m replayer --mode bulk  --sample 1000 --reset   # insert everything at once (development, tests)
    python -m replayer --mode paced --sample 1000 --reset   # insert each event when the replay clock reaches it
"""

import argparse
import time
from datetime import UTC, datetime

import pandas as pd

from replayer import db, events, olist
from replayer.config import load_db_settings, load_replay_config


def utc_now() -> pd.Timestamp:
    # Naive UTC, because the DATETIME2 columns are naive and inserted_at is SYSUTCDATETIME().
    return pd.Timestamp(datetime.now(UTC).replace(tzinfo=None))


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m replayer", description="Replay Olist orders as order events.")
    p.add_argument("--mode", choices=["bulk", "paced"], required=True)
    p.add_argument("--sample", type=int, help="number of orders (overrides config.toml; 0 = all)")
    p.add_argument("--start", help="replay clock start, ISO UTC (bulk only; default: now). Fix it for repeatable runs")
    p.add_argument("--reset", action="store_true", help="empty dbo.order_events first (deletes all events)")
    return p.parse_args()


def replay_paced(conn, scheduled: pd.DataFrame, tick_seconds: float, batch_size: int) -> None:
    """Wake every tick and insert every event whose event_time has passed. Never sends an event early."""
    rows = db.to_rows(scheduled)
    times = scheduled["event_time"]
    sent = 0
    while sent < len(rows):
        due = int(times.searchsorted(utc_now(), side="right"))  # events with event_time <= now
        if due > sent:
            db.insert_rows(conn, rows[sent:due], batch_size)
            sent = due
            print(f"\r{sent:,}/{len(rows):,} events sent", end="", flush=True)
        else:
            time.sleep(tick_seconds)
    print()


def main() -> None:
    args = parse_args()
    cfg = load_replay_config()
    n_orders = cfg.sample_orders if args.sample is None else args.sample

    data = olist.load(cfg.dataset_dir)
    chosen = events.sample_order_ids(data.orders["order_id"], n_orders, cfg.seed)
    orders = data.orders[data.orders["order_id"].isin(chosen)]
    built = events.build_events(orders, olist.order_attributes(data))

    if args.mode == "paced":
        if args.start:
            raise SystemExit("--start only applies to bulk mode; paced mode starts now")
        replay_start = utc_now().ceil("s") + pd.Timedelta(seconds=2)  # small lead so the first events aren't late
    else:
        replay_start = pd.Timestamp(args.start) if args.start else utc_now().floor("s")
    scheduled = events.schedule(built, replay_start, cfg.compression_factor)

    print(f"orders: {len(chosen):,}  events: {len(scheduled):,}  compression: x{cfg.compression_factor:g}")
    print(scheduled["event_type"].value_counts().to_string())
    print(f"replay clock: {scheduled['event_time'].min()} -> {scheduled['event_time'].max()}")

    conn = db.connect(load_db_settings())
    try:
        if args.reset:
            db.reset(conn)
            print("dbo.order_events emptied")
        if args.mode == "bulk":
            db.insert_rows(conn, db.to_rows(scheduled), cfg.batch_size)
        else:
            replay_paced(conn, scheduled, cfg.tick_seconds, cfg.batch_size)
    finally:
        conn.close()
    print("done")


if __name__ == "__main__":
    main()
