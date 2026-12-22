from customer360.storage import CatalogStore, LocalParquetStore


def test_local_store_round_trip(spark, tmp_path):
    store = LocalParquetStore(spark, tmp_path)
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "val"])
    assert not store.exists("silver", "demo")
    store.write(df, "silver", "demo")
    assert store.exists("silver", "demo")
    assert sorted(r["id"] for r in store.read("silver", "demo").collect()) == [1, 2]


def test_local_store_overwrite_replaces_data(spark, tmp_path):
    store = LocalParquetStore(spark, tmp_path)
    store.write(spark.createDataFrame([(1,)], ["id"]), "gold", "t")
    store.write(spark.createDataFrame([(5,), (6,)], ["id"]), "gold", "t")
    assert store.read("gold", "t").count() == 2


def test_catalog_store_builds_three_level_names(spark):
    store = CatalogStore(spark, catalog="workspace")
    assert store.table_name("silver", "customers") == "workspace.silver.customers"
