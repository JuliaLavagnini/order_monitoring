"""Compare a landing Parquet file, row by row, with dbo.order_events in the database from the settings file.

Written to check the files Azure Data Factory produces before Databricks reads them: ADF chooses its own
Parquet types (timestamps can be INT96, decimals and strings can differ), and a wrong type can load as
shifted times or nulls without an error. Works for the local exporter's files too.

Usage (Azure): set ORDER_MONITORING_ENV=azure, then
    python scripts/check_landing_file.py output/adf_check/order_events_....parquet
"""

import argparse
import sys
import warnings
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # so the project packages import

from exporter.export import SCHEMA  # noqa: E402
from replayer import db  # noqa: E402
from replayer.config import env_file, load_db_settings  # noqa: E402

warnings.filterwarnings("ignore", message="pandas only supports SQLAlchemy")  # pyodbc works fine for a read

COLUMNS = [f.name for f in SCHEMA]
TIME_COLUMNS = [f.name for f in SCHEMA if str(f.type).startswith("timestamp")]

SQL = f"""
SELECT row_id, LOWER(CONVERT(VARCHAR(36), event_id)) AS event_id, {", ".join(COLUMNS[2:])}
FROM dbo.order_events;
"""


def normalise(df: pd.DataFrame) -> pd.DataFrame:
    """Same representation for both sides: naive UTC timestamps in microseconds, decimals as Decimal('0.00')."""
    df = df[COLUMNS].copy()
    for col in TIME_COLUMNS:
        values = pd.to_datetime(df[col])
        if values.dt.tz is not None:
            values = values.dt.tz_convert("UTC").dt.tz_localize(None)
        df[col] = values.astype("datetime64[us]")
    df["order_value"] = df["order_value"].map(
        lambda v: None if pd.isna(v) else Decimal(str(v)).quantize(Decimal("0.01"))
    )
    df["row_id"] = df["row_id"].astype("int64")
    return df.set_index("row_id").sort_index()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("file", type=Path)
    args = parser.parse_args()

    meta = pq.ParquetFile(args.file)
    print(f"File: {args.file.name}, {meta.metadata.num_rows:,} rows, written by {meta.metadata.created_by}")
    print("Physical types in the file:")
    for i in range(len(meta.schema)):
        col = meta.schema.column(i)
        print(f"  {col.name:<18} {col.physical_type:<11} {col.logical_type}")

    arrow = meta.read()
    expected = {f.name: str(f.type) for f in SCHEMA}
    print("Arrow types vs the local exporter's schema:")
    for field in arrow.schema:
        same = (
            "same"
            if str(field.type) == expected.get(field.name)
            else f"DIFFERENT (exporter: {expected.get(field.name)})"
        )
        print(f"  {field.name:<18} {str(field.type):<28} {same}")
    missing = [c for c in COLUMNS if c not in arrow.schema.names]
    extra = [c for c in arrow.schema.names if c not in COLUMNS]
    if missing or extra:
        raise SystemExit(f"Columns missing: {missing}, unexpected: {extra}")

    file_df = normalise(arrow.to_pandas())

    settings = load_db_settings()
    print(f"Comparing with {settings.server} / {settings.database} ({env_file().name})")
    conn = db.connect(settings)
    try:
        sql_df = normalise(pd.read_sql(SQL, conn))
    finally:
        conn.close()
    sql_df = sql_df[sql_df.index.isin(file_df.index)] if len(sql_df) > len(file_df) else sql_df

    only_file = file_df.index.difference(sql_df.index)
    only_sql = sql_df.index.difference(file_df.index)
    print(
        f"Rows: file {len(file_df):,}, database {len(sql_df):,}; "
        f"only in file {len(only_file)}, only in database {len(only_sql)}"
    )
    print(f"Distinct event_ids in file: {file_df['event_id'].nunique():,}")

    common = file_df.index.intersection(sql_df.index)
    a, b = file_df.loc[common], sql_df.loc[common]
    problems = 0
    for col in COLUMNS[1:]:
        differ = ~((a[col] == b[col]) | (a[col].isna() & b[col].isna()))
        n = int(differ.sum())
        problems += n
        detail = ""
        if n:
            rid = differ[differ].index[0]
            detail = f"  e.g. row_id {rid}: file {a.at[rid, col]!r} vs database {b.at[rid, col]!r}"
        print(f"  {col:<18} {'OK' if n == 0 else f'{n:,} rows differ'}{detail}")

    if problems or len(only_file) or len(only_sql):
        raise SystemExit("MISMATCH: fix before Databricks reads this file")
    print("Every row and column matches the database.")


if __name__ == "__main__":
    main()
