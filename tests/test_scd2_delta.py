"""The Delta MERGE implementation must give the same dimension as apply_scd2()."""

from datetime import date

import pytest

from customer360.scd2 import apply_scd2, merge_scd2_delta

KEY = "common_customer_id"
TRACKED = ["address_token", "city"]
SCHEMA = "common_customer_id string, address_token string, city string, name_token string"
COLS = [KEY, "address_token", "city", "name_token", "effective_from", "effective_to", "is_current"]


def _rows(df):
    return sorted(tuple(r) for r in df.select(*COLS).collect())


def test_delta_merge_matches_dataframe_implementation(delta_spark):
    spark = delta_spark
    table = "default.dim_customer_delta_test"
    spark.sql(f"DROP TABLE IF EXISTS {table}")

    loads = [
        (date(2026, 12, 1), [("C1", "A_1", "Pune", "N_1"), ("C2", "A_2", "Mumbai", "N_2")]),
        (date(2026, 12, 16), [("C1", "A_9", "Chennai", "N_1"), ("C2", "A_2", "Mumbai", "N_2b"),
                              ("C3", "A_3", "Pune", "N_3")]),
        (date(2027, 1, 1), [("C1", "A_7", "Kolkata", "N_1")]),
        (date(2027, 1, 1), [("C1", "A_8", "Pune", "N_1b")]),  # corrected on the same day
    ]

    expected = None
    for day, rows in loads:
        snap = spark.createDataFrame(rows, SCHEMA)
        merge_scd2_delta(spark, table, snap, KEY, TRACKED, day)
        expected = apply_scd2(expected, snap, KEY, TRACKED, day)

    assert _rows(spark.table(table)) == _rows(expected)

    older_name = spark.createDataFrame([("C1", "A_8", "Pune", "N_OLD")], SCHEMA)
    with pytest.raises(ValueError, match="older than"):
        merge_scd2_delta(spark, table, older_name, KEY, TRACKED, date(2026, 12, 20))

    late = spark.createDataFrame([("C1", "A_0", "Mumbai", "N_1")], SCHEMA)
    with pytest.raises(ValueError, match="older than"):
        merge_scd2_delta(spark, table, late, KEY, TRACKED, date(2026, 12, 20))
    spark.sql(f"DROP TABLE IF EXISTS {table}")
