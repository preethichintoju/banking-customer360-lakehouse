import time
from datetime import date

import pytest
from pyspark.sql import functions as F

from customer360.quality import (
    ERROR,
    WARN,
    CheckResult,
    DataQualityError,
    assert_passed,
    failures,
    matches_pattern,
    max_null_rate,
    no_raw_values,
    not_null,
    one_current_row_per_key,
    referential_integrity,
    results_to_df,
    row_count_equal,
    unique,
    valid_effective_dates,
)


@pytest.fixture
def people(spark):
    return spark.createDataFrame(
        [("C1", "XXXXXX1234"), ("C2", None), ("C2", "98765XXXXX")], "id string, mobile string"
    )


def test_row_count_equal(spark, people):
    assert row_count_equal("t", people, people).passed
    result = row_count_equal("t", people, people.limit(1))
    assert not result.passed and result.observed == "3" and result.expected == "1"


def test_not_null(people):
    assert not_null(people, "t", ["id"]).passed
    result = not_null(people, "t", ["id", "mobile"])
    assert not result.passed and result.observed.startswith("1 ")


def test_unique(people):
    result = unique(people, "t", ["id"])
    assert not result.passed and result.observed.startswith("1 ")
    assert unique(people, "t", ["id", "mobile"]).passed


def test_matches_pattern_ignores_nulls(people):
    result = matches_pattern(people, "t", "mobile", r"^X{6}[0-9]{4}$")
    assert not result.passed and result.observed.startswith("1 ")


def test_referential_integrity_counts_orphans_and_null_keys(spark):
    parent = spark.createDataFrame([("C1",), ("C2",)], "id string")
    child = spark.createDataFrame([("A1", "C1"), ("A2", "C9"), ("A3", None)], "acc string, cust string")
    result = referential_integrity(child, "cust", parent, "id", "accounts")
    assert not result.passed and result.observed.startswith("2 ")
    ok = spark.createDataFrame([("A1", "C1")], "acc string, cust string")
    assert referential_integrity(ok, "cust", parent, "id", "accounts").passed


def test_no_raw_values_detects_leaked_pii(spark):
    raw = spark.createDataFrame([("PRIYA SHARMA", "9876543210")], "name string, mobile string")
    clean = spark.createDataFrame([("N_ABC", "XXXXXX3210")], "name_token string, mobile_masked string")
    leaked = spark.createDataFrame([("N_ABC", "9876543210")], "name_token string, mobile_masked string")
    cols = ["name_token", "mobile_masked"]
    assert no_raw_values(clean, cols, raw, ["name", "mobile"], "t").passed
    assert not no_raw_values(leaked, cols, raw, ["name", "mobile"], "t").passed


def _dim(spark, rows):
    return spark.createDataFrame(
        rows, "id string, effective_from date, effective_to date, is_current boolean"
    )


def test_one_current_row_per_key(spark):
    good = _dim(spark, [("C1", date(2026, 1, 1), date(2026, 5, 31), False),
                        ("C1", date(2026, 6, 1), None, True)])
    two_current = _dim(spark, [("C1", date(2026, 1, 1), None, True), ("C1", date(2026, 6, 1), None, True)])
    none_current = _dim(spark, [("C1", date(2026, 1, 1), date(2026, 5, 31), False)])
    assert one_current_row_per_key(good, "id", "dim").passed
    assert not one_current_row_per_key(two_current, "id", "dim").passed
    assert not one_current_row_per_key(none_current, "id", "dim").passed


def test_valid_effective_dates(spark):
    good = _dim(spark, [("C1", date(2026, 1, 1), date(2026, 5, 31), False),
                        ("C1", date(2026, 6, 1), None, True)])
    backwards = _dim(spark, [("C1", date(2026, 6, 1), date(2026, 1, 1), False)])
    open_but_closed = _dim(spark, [("C1", date(2026, 6, 1), None, False)])
    assert valid_effective_dates(good, "dim").passed
    assert not valid_effective_dates(backwards, "dim").passed
    assert not valid_effective_dates(open_but_closed, "dim").passed


def test_assert_passed_raises_with_every_error_listed():
    results = [
        CheckResult("a", "t1", False, "3", "0"),
        CheckResult("b", "t2", False, "1", "0"),
        CheckResult("c", "t3", True, "0", "0"),
    ]
    with pytest.raises(DataQualityError) as exc:
        assert_passed(results)
    assert "2 data quality check(s) failed" in str(exc.value)
    assert "t1: a" in str(exc.value) and "t2: b" in str(exc.value)


def test_warnings_do_not_fail_the_run():
    results = [CheckResult("a", "t", False, "5", "0", WARN), CheckResult("b", "t", True, "0", "0")]
    assert_passed(results)
    assert len(failures(results, WARN)) == 1
    assert failures(results, ERROR) == []


def test_results_to_df(spark):
    results = [CheckResult("a", "t", True, "0", "0"), CheckResult("b", "t", False, "2", "0", WARN)]
    df = results_to_df(spark, results, date(2026, 12, 1))
    rows = {r["check"]: r for r in df.collect()}
    assert rows["b"]["severity"] == "warn" and rows["b"]["passed"] is False
    assert rows["a"]["run_date"] == date(2026, 12, 1)
    assert df.filter("checked_at IS NULL").count() == 0


def test_checked_at_is_correct_when_the_machine_is_not_on_utc(spark, monkeypatch):
    with monkeypatch.context() as m:
        m.setenv("TZ", "Asia/Kolkata")
        time.tzset()
        df = results_to_df(spark, [CheckResult("a", "t", True, "0", "0")], date(2026, 12, 1))
        stored = df.select(F.unix_timestamp("checked_at")).first()[0]
    time.tzset()
    assert abs(stored - time.time()) < 300


def test_max_null_rate_reports_the_worst_group(spark):
    df = spark.createDataFrame(
        [("CORE", 1), ("CORE", 2), ("CORE", 3), ("LOANS", 4), ("LOANS", None)], "system string, v int"
    )
    assert max_null_rate(df, "t", ["v"], 0.25).passed  # 1 in 5 overall
    result = max_null_rate(df, "t", ["v"], 0.25, by="system")
    assert not result.passed and result.observed == "50.0% null (v, LOANS)"


def test_not_null_also_rejects_blank_strings(spark):
    df = spark.createDataFrame([("A",), (" ",)], "id string")
    assert not not_null(df, "t", ["id"]).passed
