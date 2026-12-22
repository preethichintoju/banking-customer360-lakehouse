from datetime import date

import pytest

from customer360.scd2 import apply_scd2

KEY = "common_customer_id"
TRACKED = ["address_token", "city"]
SCHEMA = "common_customer_id string, address_token string, city string, name_token string"
DAY1 = date(2026, 12, 1)
DAY2 = date(2026, 12, 16)


def snapshot(spark, rows):
    return spark.createDataFrame(rows, SCHEMA)


def by_key(dim, key_value):
    return sorted(
        (r.asDict() for r in dim.filter(f"{KEY} = '{key_value}'").collect()),
        key=lambda r: r["effective_from"],
    )


@pytest.fixture
def first_load(spark):
    s1 = snapshot(spark, [("C1", "A_1", "Pune", "N_1"), ("C2", "A_2", "Mumbai", "N_2")])
    return apply_scd2(None, s1, KEY, TRACKED, DAY1)


def test_first_load_creates_one_current_row_per_customer(first_load):
    rows = first_load.collect()
    assert len(rows) == 2
    assert all(r["is_current"] and r["effective_to"] is None for r in rows)
    assert all(r["effective_from"] == DAY1 for r in rows)


def test_changed_address_closes_old_row_and_opens_new_one(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_9", "Chennai", "N_1"), ("C2", "A_2", "Mumbai", "N_2")])
    dim = apply_scd2(first_load, s2, KEY, TRACKED, DAY2)

    old, new = by_key(dim, "C1")
    assert old["address_token"] == "A_1" and not old["is_current"]
    assert old["effective_to"] == date(2026, 12, 15)
    assert new["address_token"] == "A_9" and new["city"] == "Chennai"
    assert new["is_current"] and new["effective_from"] == DAY2 and new["effective_to"] is None
    assert old["customer_sk"] != new["customer_sk"]


def test_unchanged_customer_keeps_single_version(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_1", "Pune", "N_1"), ("C2", "A_2", "Mumbai", "N_2")])
    dim = apply_scd2(first_load, s2, KEY, TRACKED, DAY2)
    assert dim.count() == 2
    assert by_key(dim, "C2")[0]["effective_from"] == DAY1


def test_untracked_attribute_is_updated_in_place(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_1", "Pune", "N_NEW"), ("C2", "A_2", "Mumbai", "N_2")])
    dim = apply_scd2(first_load, s2, KEY, TRACKED, DAY2)
    rows = by_key(dim, "C1")
    assert len(rows) == 1
    assert rows[0]["name_token"] == "N_NEW"
    assert rows[0]["effective_from"] == DAY1


def test_new_customer_is_inserted(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_1", "Pune", "N_1"), ("C2", "A_2", "Mumbai", "N_2"),
                          ("C3", "A_3", "Pune", "N_3")])
    dim = apply_scd2(first_load, s2, KEY, TRACKED, DAY2)
    (row,) = by_key(dim, "C3")
    assert row["is_current"] and row["effective_from"] == DAY2


def test_customer_missing_from_snapshot_is_not_deleted(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_1", "Pune", "N_1")])
    dim = apply_scd2(first_load, s2, KEY, TRACKED, DAY2)
    (row,) = by_key(dim, "C2")
    assert row["is_current"]


def test_null_to_value_counts_as_a_change(spark):
    s1 = snapshot(spark, [("C1", None, "Pune", "N_1")])
    s2 = snapshot(spark, [("C1", "A_1", "Pune", "N_1")])
    dim = apply_scd2(apply_scd2(None, s1, KEY, TRACKED, DAY1), s2, KEY, TRACKED, DAY2)
    assert len(by_key(dim, "C1")) == 2


def test_history_is_preserved_over_several_loads(spark, first_load):
    day3 = date(2027, 1, 1)
    s2 = snapshot(spark, [("C1", "A_9", "Chennai", "N_1")])
    s3 = snapshot(spark, [("C1", "A_7", "Kolkata", "N_1")])
    dim = apply_scd2(apply_scd2(first_load, s2, KEY, TRACKED, DAY2), s3, KEY, TRACKED, day3)
    versions = by_key(dim, "C1")
    assert [v["city"] for v in versions] == ["Pune", "Chennai", "Kolkata"]
    assert [v["is_current"] for v in versions] == [False, False, True]
    assert dim.filter("is_current").groupBy(KEY).count().filter("count > 1").count() == 0


def test_rerunning_the_same_snapshot_changes_nothing(spark, first_load):
    s1 = snapshot(spark, [("C1", "A_1", "Pune", "N_1"), ("C2", "A_2", "Mumbai", "N_2")])
    again = apply_scd2(first_load, s1, KEY, TRACKED, DAY1)
    cols = ["customer_sk", KEY, "effective_from", "is_current"]
    assert sorted(again.select(cols).collect()) == sorted(first_load.select(cols).collect())


def test_unknown_tracked_column_is_rejected(spark):
    s1 = snapshot(spark, [("C1", "A_1", "Pune", "N_1")])
    with pytest.raises(ValueError):
        apply_scd2(None, s1, KEY, ["postcode"], DAY1)


def test_duplicate_keys_in_snapshot_are_rejected(spark):
    s1 = snapshot(spark, [("C1", "A_1", "Pune", "N_1"), ("C1", "A_2", "Pune", "N_1")])
    with pytest.raises(ValueError, match="duplicate"):
        apply_scd2(None, s1, KEY, TRACKED, DAY1)


def test_second_change_on_the_same_day_replaces_that_days_version(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_9", "Chennai", "N_1")])
    s3 = snapshot(spark, [("C1", "A_7", "Kolkata", "N_1")])
    dim = apply_scd2(apply_scd2(first_load, s2, KEY, TRACKED, DAY2), s3, KEY, TRACKED, DAY2)
    old, new = by_key(dim, "C1")
    assert old["city"] == "Pune" and old["effective_to"] == date(2026, 12, 15)
    assert new["city"] == "Kolkata" and new["effective_from"] == DAY2 and new["is_current"]


def test_change_dated_before_the_current_version_is_rejected(spark, first_load):
    s2 = snapshot(spark, [("C1", "A_9", "Chennai", "N_1")])
    with pytest.raises(ValueError, match="older than"):
        apply_scd2(first_load, s2, KEY, TRACKED, date(2026, 11, 30))


def test_older_snapshot_does_not_overwrite_a_newer_untracked_value(spark):
    s1 = snapshot(spark, [("C1", "A_1", "Pune", "N_NEW")])
    older = snapshot(spark, [("C1", "A_1", "Pune", "N_OLD")])
    dim = apply_scd2(None, s1, KEY, TRACKED, DAY2)
    with pytest.raises(ValueError, match="older than"):
        apply_scd2(dim, older, KEY, TRACKED, DAY1)
