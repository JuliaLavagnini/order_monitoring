"""Writes events to dbo.order_events."""

import math
from collections.abc import Iterator

import pandas as pd
import pyodbc

from replayer.config import DbSettings

COLUMNS = [
    "event_id",
    "order_id",
    "event_type",
    "source_event_time",
    "event_time",
    "shipping_deadline",
    "customer_state",
    "order_value",
    "is_injected_fault",
    "fault_type",
]
INSERT_SQL = f"INSERT INTO dbo.order_events ({', '.join(COLUMNS)}) VALUES ({', '.join('?' * len(COLUMNS))})"
# inserted_at is NOT sent: the database fills it (DEFAULT SYSUTCDATETIME()), so it records when the row
# actually arrived. That is what ADF's watermark needs, and the replayer can't fake it.

Row = tuple[object, ...]


def connect(settings: DbSettings) -> pyodbc.Connection:
    return pyodbc.connect(settings.connection_string(), autocommit=False)


def _value(v: object) -> object:
    """pandas values to plain Python values pyodbc understands. NaN/NaT become NULL."""
    if v is None or (isinstance(v, float) and math.isnan(v)) or v is pd.NaT:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    return v


def to_rows(events: pd.DataFrame) -> list[Row]:
    return [
        (str(r[0]), *(_value(v) for v in r[1:]))  # UUID as text; SQL Server converts it to UNIQUEIDENTIFIER
        for r in events[COLUMNS].itertuples(index=False, name=None)
    ]


def count_rows(conn: pyodbc.Connection) -> int:
    return conn.cursor().execute("SELECT COUNT_BIG(*) FROM dbo.order_events;").fetchval()


def _chunks(rows: list[Row], size: int) -> Iterator[list[Row]]:
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


def insert_rows(conn: pyodbc.Connection, rows: list[Row], batch_size: int) -> None:
    """Insert in batches, one commit per batch. A batch is all or nothing."""
    cursor = conn.cursor()
    # Sends a whole batch in one round trip instead of one per row (much faster over a network).
    cursor.fast_executemany = True
    for chunk in _chunks(rows, batch_size):
        cursor.executemany(INSERT_SQL, chunk)
        conn.commit()


def reset(conn: pyodbc.Connection) -> None:
    """Empty the table for a fresh run. Development only: this deletes every event."""
    conn.cursor().execute("TRUNCATE TABLE dbo.order_events;")  # also restarts the row_id IDENTITY at 1
    conn.commit()
