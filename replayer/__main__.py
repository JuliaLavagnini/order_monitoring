"""Command line entry point.

    python -m replayer --mode bulk  --sample 1000 --reset               # faulted run, all at once
    python -m replayer --mode bulk  --sample 1000 --reset --no-faults   # baseline run, same events and times
    python -m replayer --mode paced --sample 1000 --reset               # each row sent when the replay clock reaches it
"""

import argparse
import json
import time
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd

from replayer import db, events, faults, olist
from replayer.config import PROJECT_ROOT, load_db_settings, load_fault_config, load_replay_config


def utc_now() -> pd.Timestamp:
    # Naive UTC, because the DATETIME2 columns are naive and inserted_at is SYSUTCDATETIME().
    return pd.Timestamp(datetime.now(UTC).replace(tzinfo=None))


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="python -m replayer", description="Replay Olist orders as order events.")
    p.add_argument("--mode", choices=["bulk", "paced"], required=True)
    p.add_argument("--sample", type=int, help="number of orders (overrides config.toml; 0 = all)")
    p.add_argument("--start", help="replay clock start, ISO UTC (bulk only; default: now). Fix it for repeatable runs")
    p.add_argument("--no-faults", action="store_true", help="baseline run: inject nothing")
    p.add_argument("--manifest", type=Path, default=PROJECT_ROOT / "output" / "manifest.json")
    table = p.add_mutually_exclusive_group()
    table.add_argument("--reset", action="store_true", help="empty dbo.order_events first (deletes all events)")
    table.add_argument("--append", action="store_true", help="add to a table that already has rows")
    return p.parse_args()


def replay_paced(conn, to_send: pd.DataFrame, tick_seconds: float, batch_size: int) -> None:
    """Wake every tick and insert every row whose send_at has passed. Never sends a row early."""
    rows = db.to_rows(to_send)
    send_times = to_send["send_at"]
    sent = 0
    while sent < len(rows):
        due = int(send_times.searchsorted(utc_now(), side="right"))  # rows with send_at <= now
        if due > sent:
            db.insert_rows(conn, rows[sent:due], batch_size)
            sent = due
            print(f"\r{sent:,}/{len(rows):,} rows sent", end="", flush=True)
        else:
            time.sleep(tick_seconds)
    print()


def write_manifest(path: Path, header: dict, manifest: faults.Manifest) -> None:
    counts = pd.Series([m["fault_type"] for m in manifest], dtype=str).value_counts().to_dict()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({**header, "fault_counts": counts, "faults": manifest}, indent=2), encoding="utf-8")


def main() -> None:
    args = parse_args()
    cfg = load_replay_config()
    fault_cfg = load_fault_config()
    if args.no_faults:
        fault_cfg = fault_cfg.without_faults()
    n_orders = cfg.sample_orders if args.sample is None else args.sample
    if args.mode == "paced" and args.start:
        raise SystemExit("--start only applies to bulk mode; paced mode starts now")

    conn = db.connect(load_db_settings())
    try:
        # Check the table before doing anything else, so a refused run leaves no trace (no manifest written).
        if not args.reset and not args.append and (existing := db.count_rows(conn)) > 0:
            # Re-sending the same events would create rows that look exactly like injected duplicates
            # but aren't in the manifest, and the end-to-end test would fail for the wrong reason.
            raise SystemExit(f"dbo.order_events already has {existing:,} rows: use --reset or --append")
        run(args, cfg, fault_cfg, n_orders, conn)
    finally:
        conn.close()
    print("done")


def run(args: argparse.Namespace, cfg, fault_cfg, n_orders: int, conn) -> None:
    data = olist.load(cfg.dataset_dir)
    chosen = events.sample_order_ids(data.orders["order_id"], n_orders, cfg.seed)
    orders = data.orders[data.orders["order_id"].isin(chosen)]
    built = events.build_events(orders, olist.order_attributes(data))

    if args.mode == "paced":
        replay_start = utc_now().ceil("s") + pd.Timedelta(seconds=2)  # small lead so the first rows aren't late
    else:
        replay_start = pd.Timestamp(args.start) if args.start else utc_now().floor("s")

    # Schedule the real events first, then inject faults: the baseline and the faulted run share every event_time.
    scheduled = events.schedule(built, replay_start, cfg.compression_factor)
    to_send, manifest = faults.inject(scheduled, fault_cfg, cfg.seed)

    print(f"orders: {len(chosen):,}  real events: {len(scheduled):,}  rows to send: {len(to_send):,}")
    print(f"faults: {len(manifest):,} ({'baseline, none injected' if args.no_faults else 'see manifest'})")
    print(f"replay clock: {scheduled['event_time'].min()} -> {scheduled['event_time'].max()}")

    if args.reset:
        db.reset(conn)
        print("dbo.order_events emptied")
    if args.mode == "bulk":
        db.insert_rows(conn, db.to_rows(to_send), cfg.batch_size)
    else:
        replay_paced(conn, to_send, cfg.tick_seconds, cfg.batch_size)

    # Written only after every row is in, so a manifest on disk always describes a completed run.
    write_manifest(
        args.manifest,
        {
            "seed": cfg.seed,
            "orders": len(chosen),
            "replay_start": replay_start.isoformat(),
            "compression_factor": cfg.compression_factor,
            "last_event_time": scheduled["event_time"].max().isoformat(),
            "real_events": len(scheduled),
            "rows_sent": len(to_send),
        },
        manifest,
    )
    print(f"manifest: {args.manifest}")


if __name__ == "__main__":
    main()
