from pathlib import Path

import pytest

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


def test_local_store_can_overwrite_a_table_it_just_read(spark, tmp_path):
    store = LocalParquetStore(spark, tmp_path)
    store.write(spark.createDataFrame([(1,), (2,)], ["id"]), "silver", "t")
    current = store.read("silver", "t")
    store.write(current.union(spark.createDataFrame([(3,)], ["id"])), "silver", "t")
    assert sorted(r["id"] for r in store.read("silver", "t").collect()) == [1, 2, 3]
    assert not (tmp_path / "silver" / "t__tmp").exists()


def test_local_store_append(spark, tmp_path):
    store = LocalParquetStore(spark, tmp_path)
    store.write(spark.createDataFrame([(1,)], ["id"]), "gold", "log", mode="append")
    store.write(spark.createDataFrame([(2,)], ["id"]), "gold", "log", mode="append")
    assert store.read("gold", "log").count() == 2


@pytest.mark.parametrize("dies_at", [1, 2])
def test_table_survives_a_crash_while_it_is_being_replaced(spark, tmp_path, monkeypatch, dies_at):
    store = LocalParquetStore(spark, tmp_path)
    store.write(spark.createDataFrame([(1,)], ["id"]), "silver", "t")
    real, calls = Path.rename, []

    def rename(self, target):
        calls.append(target)
        if len(calls) == dies_at:
            raise OSError("machine stopped")
        return real(self, target)

    with monkeypatch.context() as m:
        m.setattr(Path, "rename", rename)
        with pytest.raises(OSError):
            store.write(spark.createDataFrame([(2,)], ["id"]), "silver", "t")
    assert LocalParquetStore(spark, tmp_path).exists("silver", "t")
    assert [r["id"] for r in store.read("silver", "t").collect()] == [1]
