"""Data quality checks.

Each check returns a CheckResult instead of raising, so one run reports every
problem at once. assert_passed() then fails the job if any "error" check failed;
"warn" checks are recorded but don't stop the pipeline.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

ERROR = "error"
WARN = "warn"


class DataQualityError(Exception):
    pass


@dataclass(frozen=True)
class CheckResult:
    check: str
    table: str
    passed: bool
    observed: str
    expected: str
    severity: str = ERROR


def row_count_equal(table: str, actual: DataFrame, expected: DataFrame, severity: str = ERROR) -> CheckResult:
    a, e = actual.count(), expected.count()
    return CheckResult("row_count_equal", table, a == e, str(a), str(e), severity)


def not_empty(df: DataFrame, table: str, severity: str = ERROR) -> CheckResult:
    rows = df.count()
    return CheckResult("not_empty", table, rows > 0, f"{rows} rows", "at least 1", severity)


def not_null(df: DataFrame, table: str, cols: list[str], severity: str = ERROR) -> CheckResult:
    cond = F.lit(False)
    for c in cols:
        cond = cond | F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
    bad = df.filter(cond).count()  # blank strings count as missing
    name = f"not_null({', '.join(cols)})"
    return CheckResult(name, table, bad == 0, f"{bad} rows with nulls", "0", severity)


def max_null_rate(
    df: DataFrame, table: str, cols: list[str], max_rate: float, by: str | None = None, severity: str = ERROR
) -> CheckResult:
    """Values that can't be parsed become null in silver. A few are normal, but many mean
    the feed is broken. With `by`, every group (e.g. source system) is checked on its own."""
    null_rates = [F.avg(F.col(c).isNull().cast("int")).alias(c) for c in cols]
    rates = df.groupBy(*([by] if by else [])).agg(*null_rates)
    worst, where = 0.0, "none"
    for row in rates.collect():
        for c in cols:
            if (row[c] or 0.0) > worst:
                worst, where = row[c], f"{c}, {row[by]}" if by else c
    name = f"max_null_rate({', '.join(cols)})"
    observed = f"{worst:.1%} null ({where})"
    return CheckResult(name, table, worst <= max_rate, observed, f"<= {max_rate:.0%}", severity)


def unique(df: DataFrame, table: str, cols: list[str], severity: str = ERROR) -> CheckResult:
    dupes = df.groupBy(*cols).count().filter("count > 1").count()
    name = f"unique({', '.join(cols)})"
    return CheckResult(name, table, dupes == 0, f"{dupes} duplicated keys", "0", severity)


def matches_pattern(df: DataFrame, table: str, col: str, pattern: str, severity: str = ERROR) -> CheckResult:
    bad = df.filter(F.col(col).isNotNull() & ~F.col(col).rlike(pattern)).count()
    return CheckResult(f"matches_pattern({col})", table, bad == 0, f"{bad} rows not matching", "0", severity)


def referential_integrity(
    child: DataFrame, child_key: str, parent: DataFrame, parent_key: str, table: str, severity: str = ERROR
) -> CheckResult:
    keys = parent.select(F.col(parent_key).alias("_pk")).distinct()
    orphans = (
        child.filter(F.col(child_key).isNotNull())
        .join(keys, F.col(child_key) == F.col("_pk"), "left_anti")
        .count()
    )
    nulls = child.filter(F.col(child_key).isNull()).count()
    bad = orphans + nulls
    return CheckResult(
        f"referential_integrity({child_key} -> {parent_key})", table, bad == 0,
        f"{bad} rows without a parent", "0", severity,
    )


def no_raw_values(
    masked: DataFrame, masked_cols: list[str], raw: DataFrame, raw_cols: list[str], table: str
) -> CheckResult:
    """No value from the raw PII columns may appear in any column of the masked table."""
    raw_values = None
    for c in raw_cols:
        vals = raw.select(F.col(c).cast("string").alias("_v")).filter(F.col("_v").isNotNull())
        raw_values = vals if raw_values is None else raw_values.unionByName(vals)
    raw_values = raw_values.distinct()
    leaks = 0
    for c in masked_cols:
        leaks += masked.join(raw_values, F.col(c).cast("string") == F.col("_v"), "left_semi").count()
    return CheckResult("no_raw_pii", table, leaks == 0, f"{leaks} raw values found", "0", ERROR)


def one_current_row_per_key(dim: DataFrame, key: str, table: str) -> CheckResult:
    keys = dim.select(key).distinct().count()
    bad = keys - dim.filter("is_current").groupBy(key).count().filter("count = 1").count()
    return CheckResult(
        "one_current_row_per_key", table, bad == 0, f"{bad} keys without exactly one current row", "0"
    )


def valid_effective_dates(dim: DataFrame, table: str) -> CheckResult:
    bad = dim.filter(
        (F.col("effective_to").isNotNull() & (F.col("effective_to") < F.col("effective_from")))
        | (F.col("is_current") & F.col("effective_to").isNotNull())
        | (~F.col("is_current") & F.col("effective_to").isNull())
    ).count()
    return CheckResult("valid_effective_dates", table, bad == 0, f"{bad} rows with bad dates", "0")


def failures(results: list[CheckResult], severity: str = ERROR) -> list[CheckResult]:
    return [r for r in results if not r.passed and r.severity == severity]


def assert_passed(results: list[CheckResult]) -> None:
    failed = failures(results)
    if failed:
        lines = [f"- {r.table}: {r.check} observed {r.observed}, expected {r.expected}" for r in failed]
        raise DataQualityError(f"{len(failed)} data quality check(s) failed:\n" + "\n".join(lines))


def results_to_df(spark: SparkSession, results: list[CheckResult], run_date: date) -> DataFrame:
    checked_at = datetime.now(timezone.utc)
    rows = [{**asdict(r), "run_date": run_date, "checked_at": checked_at} for r in results]
    schema = (
        "check string, table string, passed boolean, observed string, expected string,"
        " severity string, run_date date, checked_at timestamp"
    )
    return spark.createDataFrame(rows, schema)
