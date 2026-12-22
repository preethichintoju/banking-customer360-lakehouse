"""Bronze layer: land source files as-is, plus audit columns."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from customer360.schemas import SOURCE_COLUMNS, SOURCE_SYSTEM, raw_schema

AUDIT_COLUMNS = ["_source_system", "_source_file", "_batch_id", "_ingested_at"]


def read_source(spark: SparkSession, path: str, table: str) -> DataFrame:
    """Read one source CSV with its raw (all-string) schema.

    A file whose header doesn't match is rejected. By default Spark ignores the header and
    fills columns by position, so a reordered file would put addresses in the city column.
    """
    return (
        spark.read.option("header", True)
        .option("enforceSchema", False)
        .option("escape", '"')  # quotes inside a value are doubled ("")
        .option("mode", "PERMISSIVE")
        .schema(raw_schema(table))
        .csv(path)
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def add_audit_columns(df: DataFrame, table: str, batch_id: str, ingested_at: datetime) -> DataFrame:
    if "_source_file" not in df.columns:
        df = df.withColumn("_source_file", F.lit(None).cast("string"))
    return (
        df.withColumn("_source_system", F.lit(SOURCE_SYSTEM[table]))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
        .select(*SOURCE_COLUMNS[table], *AUDIT_COLUMNS)
    )


def ingest_all(
    spark: SparkSession, raw_dir: str | Path, batch_id: str, ingested_at: datetime | None = None
) -> dict[str, DataFrame]:
    """Read every known source file from raw_dir. Missing files raise early."""
    ingested_at = ingested_at or datetime.now(timezone.utc)
    # Local folders and Databricks /Volumes paths can both be checked with pathlib;
    # cloud URIs (s3://, abfss://) are left for Spark to resolve.
    checkable = "://" not in str(raw_dir)
    out = {}
    for table in SOURCE_COLUMNS:
        path = f"{str(raw_dir).rstrip('/')}/{table}.csv"
        if checkable and not Path(path).exists():
            raise FileNotFoundError(f"Source file missing: {path}")
        out[table] = add_audit_columns(read_source(spark, path, table), table, batch_id, ingested_at)
    return out
