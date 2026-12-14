"""The watermark pattern, the same steps ADF will run in Phase 4:

1. Read the old watermark from dbo.export_watermark (the highest inserted_at already exported).
2. Work out the new upper bound: the highest inserted_at that is at least settle_seconds old.
3. Copy rows with old < inserted_at <= new into ONE new Parquet file.
4. Only after the file is safely written, move the watermark to new.

If the process dies between 3 and 4, the next run exports the same rows again. That is at-least-once
delivery: nothing is lost, and the copies share event_ids, so silver's dedup removes them.
"""

from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

import pyarrow as pa
import pyarrow.parquet as pq

if TYPE_CHECKING:
    # Only needed for type hints. Importing pyodbc for real needs the system ODBC library, which a
    # machine running only the unit tests (CI, a container) may not have.
    import pyodbc

JOB_NAME = "order_events"

# is_injected_fault and fault_type are deliberately NOT exported. The pipeline must work without them,
# and leaving them out of the files makes that impossible to get wrong.
UTC_US = pa.timestamp("us", tz="UTC")  # the SQL columns hold UTC; saying so in the file stops Spark guessing
SCHEMA = pa.schema(
    [
        ("row_id", pa.int64()),
        ("event_id", pa.string()),
        ("order_id", pa.string()),
        ("event_type", pa.string()),
        ("source_event_time", UTC_US),
        ("event_time", UTC_US),
        ("shipping_deadline", UTC_US),
        ("inserted_at", UTC_US),
        ("customer_state", pa.string()),
        ("order_value", pa.decimal128(12, 2)),
    ]
)

SELECT_SQL = """
SELECT row_id,
       LOWER(CONVERT(VARCHAR(36), event_id)) AS event_id,  -- the driver returns GUIDs upper case; the manifest is lower
       order_id, event_type, source_event_time, event_time, shipping_deadline, inserted_at,
       customer_state, order_value
FROM dbo.order_events
WHERE inserted_at > ? AND inserted_at <= ?
ORDER BY inserted_at, row_id;
"""


def read_watermark(conn: pyodbc.Connection) -> datetime:
    value = conn.cursor().execute("SELECT watermark FROM dbo.export_watermark WHERE job_name = ?;", JOB_NAME).fetchval()
    if value is None:
        raise SystemExit("No watermark row for order_events: run sql/003_create_export_watermark.sql")
    return value


def upper_bound(conn: pyodbc.Connection, settle_seconds: int) -> datetime | None:
    """Highest inserted_at that is at least settle_seconds old, or None if there is nothing yet."""
    return (
        conn.cursor()
        .execute(
            "SELECT MAX(inserted_at) FROM dbo.order_events WHERE inserted_at <= DATEADD(SECOND, -?, SYSUTCDATETIME());",
            settle_seconds,
        )
        .fetchval()
    )


def to_table(rows: list[tuple]) -> pa.Table:
    """Rows from SELECT_SQL (in column order) to an Arrow table with the fixed schema."""
    columns = list(zip(*rows, strict=True)) if rows else [()] * len(SCHEMA)
    return pa.Table.from_arrays(
        [pa.array(col, type=field.type) for col, field in zip(columns, SCHEMA, strict=True)], schema=SCHEMA
    )


def file_name(new_watermark: datetime) -> str:
    # Named after the upper bound: unique per run, and sorting by name sorts by arrival.
    return f"order_events_{new_watermark:%Y%m%dT%H%M%S%f}.parquet"


def write_atomically(table: pa.Table, path: Path) -> None:
    """Write to a .tmp file, then rename. A reader (or the uploader) never sees a half-written .parquet file."""
    tmp = path.with_name(path.name + ".tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, path)  # atomic on the same filesystem


def export_once(conn: pyodbc.Connection, landing_dir: Path, settle_seconds: int) -> tuple[Path | None, int]:
    """One export run. Returns (file written or None, number of rows)."""
    old = read_watermark(conn)
    new = upper_bound(conn, settle_seconds)
    if new is None or new <= old:
        return None, 0  # nothing new: write no empty file, leave the watermark alone

    rows = [tuple(r) for r in conn.cursor().execute(SELECT_SQL, old, new).fetchall()]
    landing_dir.mkdir(parents=True, exist_ok=True)
    path = landing_dir / file_name(new)
    write_atomically(to_table(rows), path)

    conn.cursor().execute(
        "UPDATE dbo.export_watermark SET watermark = ?, updated_at = SYSUTCDATETIME() WHERE job_name = ?;",
        new,
        JOB_NAME,
    )
    conn.commit()
    return path, len(rows)


def reset(conn: pyodbc.Connection, landing_dir: Path) -> int:
    """Start over: watermark back to the beginning and this job's local Parquet files deleted."""
    conn.cursor().execute(
        "UPDATE dbo.export_watermark SET watermark = '1900-01-01', updated_at = SYSUTCDATETIME() WHERE job_name = ?;",
        JOB_NAME,
    )
    conn.commit()
    removed = 0
    for f in landing_dir.glob("order_events_*.parquet*"):  # only files this exporter creates
        f.unlink()
        removed += 1
    return removed
