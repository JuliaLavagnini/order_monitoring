"""End-to-end fault test (design: docs/test_design.md).

Replays the same 5,000 Olist orders twice with the real replayer code: run A with no faults (baseline),
run B with the faults from config.toml. Both go through the real pipeline code (bronze, silver, gold) in
several incremental batches. Anything that differs between A and B must be explained exactly by the manifest.

What is simulated instead of real: SQL Server and the exporter. CI has no SQL Server, so a row's arrival time
(inserted_at) is the time the replayer would send it, and rows are cut into landing files by arrival time,
the way the exporter cuts them by watermark. Auto Loader is replaced by reading each file in turn.
Both were checked separately against the real SQL Server and Databricks (see docs/progress.md).
"""

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest
from pyspark.sql import functions as F

from exporter import export
from pipeline.config import load_metrics_window, load_sla_config
from replayer import events, faults, olist
from replayer.config import load_fault_config, load_replay_config

N_ORDERS = 5000
REPLAY_START = pd.Timestamp("2026-12-14T09:00:00")
N_BATCHES = 8  # landing files per run; enough for late events to arrive in a later batch than their order

# Columns that describe the event itself. row_id, inserted_at and the _ingest columns record arrival,
# which legitimately differs between the runs.
EVENT_COLUMNS = [
    "event_id",
    "order_id",
    "event_type",
    "source_event_time",
    "event_time",
    "shipping_deadline",
    "customer_state",
    "order_value",
]


# ---------- the source side: replayer output turned into landing files ----------


def replay(with_faults: bool) -> tuple[pd.DataFrame, list[dict], pd.Timestamp]:
    """(rows in arrival order with row_id and inserted_at, manifest, last event time) for one run."""
    cfg = load_replay_config()
    fault_cfg = load_fault_config() if with_faults else load_fault_config().without_faults()
    data = olist.load(cfg.dataset_dir)
    chosen = events.sample_order_ids(data.orders["order_id"], N_ORDERS, cfg.seed)
    built = events.build_events(data.orders[data.orders["order_id"].isin(chosen)], olist.order_attributes(data))
    scheduled = events.schedule(built, REPLAY_START, cfg.compression_factor)
    to_send, manifest = faults.inject(scheduled, fault_cfg, cfg.seed)
    # What SQL Server would add: an identity in arrival order and the arrival time.
    arrived = to_send.reset_index(drop=True).assign(row_id=lambda d: d.index + 1, inserted_at=lambda d: d["send_at"])
    return arrived, manifest, scheduled["event_time"].max()


def _py(v):
    if v is None or v is pd.NaT or (isinstance(v, float) and pd.isna(v)):
        return None
    return v.to_pydatetime() if isinstance(v, pd.Timestamp) else v


def write_landing_files(arrived: pd.DataFrame, landing: Path) -> list[Path]:
    """Cut rows into N_BATCHES files by arrival time and write each with the real exporter code."""
    landing.mkdir(parents=True)
    edges = pd.date_range(arrived["inserted_at"].min(), arrived["inserted_at"].max(), periods=N_BATCHES + 1)
    batch_no = pd.cut(arrived["inserted_at"], edges, labels=False, include_lowest=True)
    paths = []
    for _, rows in arrived.groupby(batch_no, sort=True):
        tuples = [
            (
                int(r.row_id),
                str(r.event_id),  # lower-case text, as the exporter's SELECT produces it
                r.order_id,
                r.event_type,
                _py(r.source_event_time),
                _py(r.event_time),
                _py(r.shipping_deadline),
                _py(r.inserted_at),
                r.customer_state,
                None if pd.isna(r.order_value) else Decimal(f"{r.order_value:.2f}"),  # DECIMAL(12,2) in SQL
            )
            for r in rows.itertuples(index=False)
        ]
        path = landing / export.file_name(rows["inserted_at"].max().to_pydatetime())
        export.write_atomically(export.to_table(tuples), path)
        paths.append(path)
    return paths


# ---------- the pipeline side: the same functions the Databricks notebooks call ----------


def run_pipeline(spark, files: list[Path], prefix: str, as_of: datetime) -> dict[str, str]:
    from pipeline.bronze import with_ingest_metadata
    from pipeline.gold import order_anomalies, order_metrics, sla_breaches, stuck_orders
    from pipeline.order_state import build_order_state, refresh_order_state
    from pipeline.schemas import LANDING_EVENTS
    from pipeline.silver import ensure_table, merge_new_events

    names = (
        "bronze",
        "silver_events",
        "order_state",
        "stuck_orders",
        "sla_breaches",
        "order_anomalies",
        "order_metrics",
    )
    tables = {name: f"{prefix}_{name}" for name in names}
    for t in tables.values():
        spark.sql(f"DROP TABLE IF EXISTS {t}")

    for path in files:  # one pipeline run per landing file, oldest first, like scheduled availableNow runs
        batch = with_ingest_metadata(spark.read.schema(LANDING_EVENTS).parquet(str(path)))
        batch.write.format("delta").mode("append").saveAsTable(tables["bronze"])
        ensure_table(spark, tables["silver_events"], batch.schema)
        merge_new_events(batch, tables["silver_events"])
        state_schema = build_order_state(spark.table(tables["silver_events"]).limit(0)).schema
        ensure_table(spark, tables["order_state"], state_schema)
        refresh_order_state(batch, tables["silver_events"], tables["order_state"])

    sla = load_sla_config()
    state = spark.table(tables["order_state"])
    for build, name in (
        (stuck_orders, "stuck_orders"),
        (sla_breaches, "sla_breaches"),
        (order_anomalies, "order_anomalies"),
    ):
        (
            build(state, as_of, sla.fallback_replay, sla.compression_factor)
            .write.format("delta")
            .mode("overwrite")
            .saveAsTable(tables[name])
        )
    (
        order_metrics(state, as_of, load_metrics_window(), sla.fallback_replay, sla.compression_factor)
        .write.format("delta")
        .mode("overwrite")
        .saveAsTable(tables["order_metrics"])
    )
    return tables


# ---------- helpers for comparing the runs ----------


def by_key(spark, table: str, key: str, columns: list[str] | None = None) -> dict:
    df = spark.table(table)
    return {r[key]: tuple(r[c] for c in (columns or df.columns)) for r in df.collect()}


def orders_with(manifest: list[dict], fault_type: str) -> set[str]:
    return {m["order_id"] for m in manifest if m["fault_type"] == fault_type}


def events_in(manifest: list[dict], fault_type: str) -> set[str]:
    return {e["event_id"] for m in manifest if m["fault_type"] == fault_type for e in m["events"]}


@pytest.fixture(scope="module")
def runs(spark, tmp_path_factory):
    base, base_manifest, last_a = replay(with_faults=False)
    faulted, manifest, last_b = replay(with_faults=True)
    assert base_manifest == []
    assert last_a == last_b  # faults never change event_time, so both runs share one evaluation time
    as_of = last_a.to_pydatetime()

    root = tmp_path_factory.mktemp("landing")
    files_a = write_landing_files(base, root / "a")
    files_b = write_landing_files(faulted, root / "b")
    return {
        "a": run_pipeline(spark, files_a, "e2e_a", as_of),
        "b": run_pipeline(spark, files_b, "e2e_b", as_of),
        "faulted": faulted,
        "manifest": manifest,
        "as_of": as_of,
    }


# ---------- the assertions from docs/test_design.md ----------


def test_the_run_contains_every_fault_type(runs):
    m = runs["manifest"]
    counts = {f: len(orders_with(m, f)) for f in ("DUPLICATE", "LATE", "MISSING_PAYMENT", "MISSING_SHIPMENT")}
    assert all(counts.values()), counts


def test_some_late_events_arrive_in_a_later_batch_than_their_order(runs):
    """Guard against a test that passes only because every late event landed in the same batch."""
    f = runs["faulted"]
    edges = pd.date_range(f["inserted_at"].min(), f["inserted_at"].max(), periods=N_BATCHES + 1)
    f = f.assign(batch=pd.cut(f["inserted_at"], edges, labels=False, include_lowest=True))
    late = f[f["is_injected_fault"].astype(bool) & (f["fault_type"] == "LATE")]
    first_batch = f[~f["is_injected_fault"].astype(bool)].groupby("order_id")["batch"].min()
    assert (late["batch"].to_numpy() > first_batch.reindex(late["order_id"]).to_numpy()).sum() > 0


def test_bronze_keeps_every_row_that_arrived(spark, runs):
    m = runs["manifest"]
    a, b = (spark.table(runs[r]["bronze"]).count() for r in ("a", "b"))
    dropped = len(events_in(m, "MISSING_PAYMENT") | events_in(m, "MISSING_SHIPMENT"))
    assert b == a + len(orders_with(m, "DUPLICATE")) - dropped


def test_silver_events_equal_the_baseline_minus_dropped_events(spark, runs):
    """Duplicates removed and late events kept: silver B is silver A, row for row, minus the dropped events."""
    m = runs["manifest"]
    a = by_key(spark, runs["a"]["silver_events"], "event_id", EVENT_COLUMNS)
    b = by_key(spark, runs["b"]["silver_events"], "event_id", EVENT_COLUMNS)
    dropped = events_in(m, "MISSING_PAYMENT") | events_in(m, "MISSING_SHIPMENT")
    assert dropped <= a.keys()
    assert b == {k: v for k, v in a.items() if k not in dropped}


def test_order_state_is_unchanged_for_duplicate_late_and_clean_orders(spark, runs):
    m = runs["manifest"]
    a = by_key(spark, runs["a"]["order_state"], "order_id")
    b = by_key(spark, runs["b"]["order_state"], "order_id")
    missing = orders_with(m, "MISSING_PAYMENT") | orders_with(m, "MISSING_SHIPMENT")
    assert a.keys() == b.keys()
    assert orders_with(m, "LATE") <= a.keys()
    assert {k: v for k, v in b.items() if k not in missing} == {k: v for k, v in a.items() if k not in missing}


def test_shipped_without_payment_flags_exactly_the_missing_payments(spark, runs):
    def flagged(run):
        rows = by_key(spark, runs[run]["order_state"], "order_id", ["shipped_without_payment"])
        return {order_id for order_id, (flag,) in rows.items() if flag}

    assert flagged("b") ^ flagged("a") == orders_with(runs["manifest"], "MISSING_PAYMENT")


def test_stuck_orders_differ_by_exactly_the_missing_shipments_past_their_deadline(spark, runs):
    m = runs["manifest"]
    a = by_key(spark, runs["a"]["stuck_orders"], "order_id")
    b = by_key(spark, runs["b"]["stuck_orders"], "order_id")

    # Expected, worked out from the replayer's own events (not the pipeline): seller deadline, or fallback.
    f = runs["faulted"]
    sla = load_sla_config()
    paid = f[f["event_type"] == "PAYMENT_COMPLETED"].groupby("order_id")["event_time"].min()
    deadline = f.groupby("order_id")["shipping_deadline"].max().fillna(paid + sla.fallback_replay)
    expected = {o for o in orders_with(m, "MISSING_SHIPMENT") if deadline[o] <= pd.Timestamp(runs["as_of"])}

    assert b.keys() ^ a.keys() == expected
    assert {k: v for k, v in b.items() if k not in expected} == a  # the shared stuck orders are identical


def test_sla_breaches_are_unchanged_except_for_missing_events(spark, runs):
    """Late events must not create breaches: late, duplicate and clean orders have identical breach rows.
    Missing shipments turn into open breaches (they are the extra stuck orders); a missing payment can only
    change an order without items, whose fallback deadline needs the payment."""
    m = runs["manifest"]
    a = by_key(spark, runs["a"]["sla_breaches"], "order_id")
    b = by_key(spark, runs["b"]["sla_breaches"], "order_id")
    missing = orders_with(m, "MISSING_PAYMENT") | orders_with(m, "MISSING_SHIPMENT")
    assert {k: v for k, v in b.items() if k not in missing} == {k: v for k, v in a.items() if k not in missing}
    assert not (orders_with(m, "LATE") & (b.keys() - a.keys()))


def test_open_breaches_are_exactly_the_stuck_orders(spark, runs):
    for run in ("a", "b"):
        breaches = by_key(spark, runs[run]["sla_breaches"], "order_id", ["breach_status"])
        open_ids = {k for k, (status,) in breaches.items() if status == "open"}
        assert open_ids == set(by_key(spark, runs[run]["stuck_orders"], "order_id"))


def anomaly_rows(spark, table: str) -> set[tuple[str, str]]:
    return {(r["order_id"], r["anomaly_type"]) for r in spark.table(table).select("order_id", "anomaly_type").collect()}


def test_order_anomalies_differ_only_on_orders_with_a_missing_event(spark, runs):
    """Duplicates and late events add no anomaly. Every anomaly of run A (the real ones) is found in run B,
    and everything B adds is on an order whose event the replayer dropped."""
    m = runs["manifest"]
    a = anomaly_rows(spark, runs["a"]["order_anomalies"])
    b = anomaly_rows(spark, runs["b"]["order_anomalies"])
    missing = orders_with(m, "MISSING_PAYMENT") | orders_with(m, "MISSING_SHIPMENT")
    assert {r for r in b if r[0] not in missing} == {r for r in a if r[0] not in missing}
    assert {o for o, _ in b - a} <= missing
    assert ({(o, "shipped_without_payment") for o in orders_with(m, "MISSING_PAYMENT")}) <= b


FLOW_COLUMNS = {
    "orders_created": "ORDER_CREATED",
    "orders_paid": "PAYMENT_COMPLETED",
    "orders_shipped": "SHIPPED",
    "orders_delivered": "DELIVERED",
}


def test_metric_totals_differ_by_exactly_the_dropped_events(spark, runs):
    """Duplicates and late events don't inflate the counts; each dropped event removes exactly one."""
    dropped = [
        e["event_type"]
        for f in runs["manifest"]
        if f["fault_type"] in ("MISSING_PAYMENT", "MISSING_SHIPMENT")
        for e in f["events"]
    ]
    a, b = (spark.table(runs[r]["order_metrics"]).agg(*(F.sum(c).alias(c) for c in FLOW_COLUMNS)).first() for r in "ab")
    assert {c: a[c] - b[c] for c in FLOW_COLUMNS} == {c: dropped.count(t) for c, t in FLOW_COLUMNS.items()}


def test_metrics_are_identical_for_orders_without_a_missing_event(spark, runs):
    """Recompute the metrics on order_state minus the orders that lost an event: A and B must agree row for row,
    including the stuck snapshots and p95, so late arrivals changed nothing."""
    from pipeline.gold import order_metrics

    m = runs["manifest"]
    missing = sorted(orders_with(m, "MISSING_PAYMENT") | orders_with(m, "MISSING_SHIPMENT"))
    sla = load_sla_config()

    def rows(run: str) -> list:
        state = spark.table(runs[run]["order_state"]).filter(~F.col("order_id").isin(missing))
        built = order_metrics(state, runs["as_of"], load_metrics_window(), sla.fallback_replay, sla.compression_factor)
        return built.collect()

    assert rows("a") == rows("b")


def test_print_results(spark, runs):
    """Not an assertion: the numbers for test_design.md and the README. Run with -s to see them."""
    m = runs["manifest"]

    def count(run: str, table: str) -> int:
        return spark.table(runs[run][table]).count()

    print(
        f"\norders replayed {N_ORDERS:,}; batches per run {N_BATCHES}; as_of {runs['as_of']}"
        f"\nduplicates {len(orders_with(m, 'DUPLICATE'))}, late {len(orders_with(m, 'LATE'))}, "
        f"missing payments {len(orders_with(m, 'MISSING_PAYMENT'))}, "
        f"missing shipments {len(orders_with(m, 'MISSING_SHIPMENT'))}"
        f"\nbronze A {count('a', 'bronze'):,}, B {count('b', 'bronze'):,}; "
        f"silver events A {count('a', 'silver_events'):,}, B {count('b', 'silver_events'):,}"
        f"\nstuck A (genuinely stuck in the sample) {count('a', 'stuck_orders')}, B {count('b', 'stuck_orders')}"
        f"\nsla breaches A {count('a', 'sla_breaches')}, B {count('b', 'sla_breaches')}"
    )
    # Real anomalies = run A, which has no faults. Olist's own order_status is used only here, as an outside
    # check on what the pipeline called stuck; the pipeline never sees it.
    for run in ("a", "b"):
        by_type = spark.table(runs[run]["order_anomalies"]).groupBy("anomaly_type").count().collect()
        print(f"order_anomalies {run.upper()}: " + ", ".join(f"{r[0]} {r[1]}" for r in sorted(by_type)))
    status = olist.load(load_replay_config().dataset_dir).orders.set_index("order_id")["order_status"]
    stuck_a = [r["order_id"] for r in spark.table(runs["a"]["stuck_orders"]).select("order_id").collect()]
    print(f"Olist order_status of the stuck orders in A: {status.loc[stuck_a].value_counts().to_dict()}")
    print("order_metrics B (expected in Free Edition):")
    spark.table(runs["b"]["order_metrics"]).drop("as_of").orderBy("window_start").show(40, truncate=False)
