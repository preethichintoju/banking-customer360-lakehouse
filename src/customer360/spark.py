"""SparkSession helper that works both locally and on Databricks."""

from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str = "customer360") -> SparkSession:
    """Return the active session (Databricks) or build a small local one."""
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
