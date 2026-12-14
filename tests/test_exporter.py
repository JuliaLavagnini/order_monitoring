"""Unit tests for the parts of the exporter that don't need a database."""

from datetime import UTC, datetime
from decimal import Decimal

import pyarrow.parquet as pq

from exporter import export


def row(row_id: int, inserted_at: datetime, **overrides) -> tuple:
    values = {
        "row_id": row_id,
        "event_id": "6f1c1f9e-0000-5000-8000-000000000000",
        "order_id": "a" * 32,
        "event_type": "SHIPPED",
        "source_event_time": datetime(2017, 1, 3, 9, 0),
        "event_time": datetime(2026, 12, 14, 9, 0, 0, 123000),
        "shipping_deadline": None,  # orders without items have no deadline
        "inserted_at": inserted_at,
        "customer_state": "SP",
        "order_value": Decimal("64.46"),
    } | overrides
    return tuple(values[f.name] for f in export.SCHEMA)


def test_to_table_keeps_types_nulls_and_microseconds():
    inserted = datetime(2026, 12, 14, 9, 0, 0, 123456)
    table = export.to_table([row(1, inserted), row(2, inserted, shipping_deadline=datetime(2026, 12, 14, 9, 2))])
    assert table.schema == export.SCHEMA
    assert table.num_rows == 2
    first = table.to_pylist()[0]
    assert first["shipping_deadline"] is None
    assert first["order_value"] == Decimal("64.46")
    # The naive UTC value from SQL Server is stored as that same instant in UTC, to the microsecond.
    assert first["inserted_at"] == inserted.replace(tzinfo=UTC)


def test_fault_columns_are_never_exported():
    assert "is_injected_fault" not in export.SCHEMA.names
    assert "fault_type" not in export.SCHEMA.names


def test_to_table_with_no_rows_gives_an_empty_table_with_the_schema():
    table = export.to_table([])
    assert table.num_rows == 0
    assert table.schema == export.SCHEMA


def test_file_names_sort_in_arrival_order():
    earlier = export.file_name(datetime(2026, 12, 14, 9, 59, 59, 999999))
    later = export.file_name(datetime(2026, 12, 14, 10, 0, 0, 1))
    assert earlier < later


def test_write_atomically_leaves_only_the_finished_file(tmp_path):
    path = tmp_path / export.file_name(datetime(2026, 12, 14, 9, 0))
    export.write_atomically(export.to_table([row(1, datetime(2026, 12, 14, 9, 0))]), path)
    assert [p.name for p in tmp_path.iterdir()] == [path.name]  # no .tmp left behind
    assert pq.read_table(path).num_rows == 1
