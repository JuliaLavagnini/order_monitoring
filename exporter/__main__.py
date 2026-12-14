"""Command line entry point.

    python -m exporter                      # one export run (what one ADF trigger would do)
    python -m exporter --every 60           # keep exporting once a minute (use alongside a paced replay)
    python -m exporter --reset              # watermark back to the start and local files deleted, then export
    python -m exporter --landing-dir output/landing/run_a
"""

import argparse
import time
import tomllib
from pathlib import Path

from exporter import export
from replayer import db
from replayer.config import PROJECT_ROOT, load_db_settings


def main() -> None:
    with (PROJECT_ROOT / "config.toml").open("rb") as f:
        cfg = tomllib.load(f)["export"]

    p = argparse.ArgumentParser(prog="python -m exporter", description="Export new order events to Parquet.")
    p.add_argument("--landing-dir", type=Path, default=PROJECT_ROOT / cfg["landing_dir"])
    p.add_argument("--settle-seconds", type=int, default=int(cfg["settle_seconds"]))
    p.add_argument("--every", type=float, help="repeat every N seconds until stopped with Ctrl+C")
    p.add_argument("--reset", action="store_true", help="reset the watermark and delete this job's local files first")
    args = p.parse_args()

    conn = db.connect(load_db_settings())
    try:
        if args.reset:
            print(f"reset: watermark cleared, {export.reset(conn, args.landing_dir)} local files deleted")
        while True:
            path, n = export.export_once(conn, args.landing_dir, args.settle_seconds)
            print(f"exported {n:,} rows -> {path.name}" if path else "nothing new to export")
            if args.every is None:
                break
            time.sleep(args.every)
    except KeyboardInterrupt:
        print("stopped")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
