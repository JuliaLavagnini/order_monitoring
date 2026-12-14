"""Shared fixtures. The Spark session is only built for tests that ask for it."""

import os
import shutil

import pytest


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    """Local Spark with Delta. Skips (instead of failing) where Java or PySpark isn't installed;
    CI on Linux has both, so these tests always run there."""
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        pytest.skip("Java not installed: Spark tests run in CI")

    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder.master("local[1]")
        .appName("order-monitoring-tests")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.shuffle.partitions", "1")  # tiny data: avoid 200 empty tasks
        # Delta reads its transaction log in 50 tasks by default; on tiny local tables that overhead dominates.
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
