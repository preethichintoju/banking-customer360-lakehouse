"""Where each layer's tables live.

Locally the pipeline writes Parquet folders; on Databricks it writes managed
Delta tables in Unity Catalog. The pipeline code only talks to a TableStore,
so the same functions run in both places.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Protocol

from pyspark.sql import DataFrame, SparkSession


class TableStore(Protocol):
    def read(self, layer: str, name: str) -> DataFrame: ...
    def write(self, df: DataFrame, layer: str, name: str, mode: str = "overwrite") -> None: ...
    def exists(self, layer: str, name: str) -> bool: ...


class LocalParquetStore:
    def __init__(self, spark: SparkSession, base_path: str | Path):
        self.spark = spark
        self.base = Path(base_path)

    def _path(self, layer: str, name: str) -> str:
        return str(self.base / layer / name)

    def _backup(self, layer: str, name: str) -> Path:
        return self.base / layer / f"{name}__old"

    def _restore(self, layer: str, name: str) -> None:
        """Put the old table back if a previous run stopped halfway through a swap."""
        final, backup = self.base / layer / name, self._backup(layer, name)
        if backup.exists() and not final.exists():
            backup.rename(final)

    def read(self, layer: str, name: str) -> DataFrame:
        self._restore(layer, name)
        return self.spark.read.parquet(self._path(layer, name))

    def write(self, df: DataFrame, layer: str, name: str, mode: str = "overwrite") -> None:
        # Write to a temp folder first and swap it in, so a job can overwrite a table it
        # read earlier in the same run (Parquet would otherwise delete its own input).
        final = self.base / layer / name
        tmp = self.base / layer / f"{name}__tmp"
        if mode == "overwrite":
            df.write.mode("overwrite").parquet(str(tmp))
            # The old table is kept until the new one is in place, so a crash can't lose it.
            self._restore(layer, name)
            backup = self._backup(layer, name)
            shutil.rmtree(backup, ignore_errors=True)
            if final.exists():
                final.rename(backup)
            tmp.rename(final)
            shutil.rmtree(backup, ignore_errors=True)
        else:
            df.write.mode(mode).parquet(str(final))

    def exists(self, layer: str, name: str) -> bool:
        self._restore(layer, name)
        return (self.base / layer / name / "_SUCCESS").exists()


class CatalogStore:
    """Delta tables named <catalog>.<layer>.<name>, e.g. workspace.silver.customers."""

    def __init__(self, spark: SparkSession, catalog: str = "workspace"):
        self.spark = spark
        self.catalog = catalog

    def table_name(self, layer: str, name: str) -> str:
        return f"{self.catalog}.{layer}.{name}"

    def ensure_schemas(self, layers: tuple[str, ...] = ("bronze", "silver", "gold")) -> None:
        for layer in layers:
            self.spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self.catalog}.{layer}")

    def read(self, layer: str, name: str) -> DataFrame:
        return self.spark.table(self.table_name(layer, name))

    def write(self, df: DataFrame, layer: str, name: str, mode: str = "overwrite") -> None:
        (df.write.format("delta").mode(mode).option("overwriteSchema", "true")
           .saveAsTable(self.table_name(layer, name)))

    def exists(self, layer: str, name: str) -> bool:
        return self.spark.catalog.tableExists(self.table_name(layer, name))
