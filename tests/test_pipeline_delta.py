"""The catalog + Delta path used on Databricks must give the same result as a local run."""

from datetime import date

from customer360.datagen import generate_dataset, write_dataset
from customer360.pipeline import run_pipeline
from customer360.storage import CatalogStore, LocalParquetStore

SALT = "pipeline-test-salt"
LAYERS = ("bronze", "silver", "gold")


class TwoLevelCatalogStore(CatalogStore):
    """Open-source Delta can't look up three-part names, which Databricks can."""

    def table_name(self, layer, name):
        return f"{layer}.{name}"


def test_two_batches_on_delta_match_the_local_run(delta_spark, tmp_path):
    spark = delta_spark
    delta = TwoLevelCatalogStore(spark, catalog="spark_catalog")
    local = LocalParquetStore(spark, tmp_path / "out")
    delta.ensure_schemas(LAYERS)
    try:
        for batch, day in ((1, date(2026, 12, 1)), (2, date(2026, 12, 16))):
            raw = tmp_path / f"raw{batch}"
            write_dataset(generate_dataset(60, seed=21, batch=batch), raw)
            for store in (delta, local):
                run_pipeline(spark, store, str(raw), day, SALT)

        for layer, table in [("silver", "customer_xref"), ("silver", "transactions"),
                             ("gold", "dim_customer"), ("gold", "customer_360")]:
            expected = local.read(layer, table)
            actual = delta.read(layer, table).select(*expected.columns)
            assert actual.count() == expected.count() > 0
            assert actual.exceptAll(expected).count() == 0, table
    finally:
        for layer in LAYERS:
            spark.sql(f"DROP SCHEMA IF EXISTS spark_catalog.{layer} CASCADE")
