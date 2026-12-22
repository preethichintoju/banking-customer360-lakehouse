"""Gold layer: customer dimension with SCD Type 2 history.

Tracked columns (address, city, ...) get a new version row whenever they change;
the old row is closed the day before the new one starts. Other attributes are
overwritten on the current row (Type 1).

If a customer changes again on the day their current version started, that version is
corrected in place. A change dated before the current version is rejected.

Two implementations of the same rules:
- apply_scd2(): pure DataFrame logic. Used for local runs and unit tests, and handy
  for back-filling a dimension in one go.
- merge_scd2_delta(): Delta Lake MERGE for Databricks, which changes only the
  affected rows instead of rewriting the table.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

SCD_COLUMNS = ["row_hash", "effective_from", "effective_to", "is_current"]
NULL_MARKER = "<null>"


def row_hash(cols: list[str]) -> Column:
    parts = [F.coalesce(F.col(c).cast("string"), F.lit(NULL_MARKER)) for c in sorted(cols)]
    return F.sha2(F.concat_ws("||", *parts), 256)


def surrogate_key(key: str) -> Column:
    return F.xxhash64(F.col(key), F.col("effective_from"))


def _check_unique_keys(df: DataFrame, key: str) -> None:
    dupes = df.groupBy(key).count().filter("count > 1").limit(5).collect()
    if dupes:
        sample = ", ".join(str(r[key]) for r in dupes)
        raise ValueError(f"Incoming snapshot has duplicate {key} values (e.g. {sample})")


def _check_not_older_than_current(joined: DataFrame, attrs: list[str], effective: date) -> None:
    """`joined` has the current rows as c and the incoming rows as i."""
    differs = F.lit(False)
    for a in attrs:
        differs = differs | ~F.col(f"c.{a}").eqNullSafe(F.col(f"i.{a}"))
    late = joined.filter(differs & (F.col("c.effective_from") > F.lit(effective))).count()
    if late:
        raise ValueError(
            f"Effective date {effective} is older than the current version of {late} changed customer(s)"
        )


def _output_columns(key: str, attrs: list[str]) -> list[str]:
    return ["customer_sk", key, *attrs, *SCD_COLUMNS]


def _as_new_versions(df: DataFrame, key: str, attrs: list[str], effective: date) -> DataFrame:
    return (
        df.withColumn("effective_from", F.lit(effective).cast("date"))
        .withColumn("effective_to", F.lit(None).cast("date"))
        .withColumn("is_current", F.lit(True))
        .withColumn("customer_sk", surrogate_key(key))
        .select(*_output_columns(key, attrs))
    )


def apply_scd2(
    current_dim: DataFrame | None,
    incoming: DataFrame,
    key: str,
    tracked: list[str],
    effective: date,
) -> DataFrame:
    """Return the full dimension after applying one snapshot of incoming data."""
    attrs = [c for c in incoming.columns if c != key]
    missing = set(tracked) - set(attrs)
    if missing:
        raise ValueError(f"Tracked columns not in incoming data: {sorted(missing)}")
    _check_unique_keys(incoming, key)

    incoming = incoming.withColumn("row_hash", row_hash(tracked))
    if current_dim is None:
        return _as_new_versions(incoming, key, attrs, effective)

    history = current_dim.filter(~F.col("is_current"))
    current = current_dim.filter(F.col("is_current"))

    cur = current.alias("c")
    inc = incoming.alias("i")
    joined = cur.join(inc, F.col(f"c.{key}") == F.col(f"i.{key}"), "full_outer")

    in_both = F.col(f"c.{key}").isNotNull() & F.col(f"i.{key}").isNotNull()
    changed = in_both & (F.col("c.row_hash") != F.col("i.row_hash"))
    unchanged = in_both & (F.col("c.row_hash") == F.col("i.row_hash"))
    only_current = F.col(f"i.{key}").isNull()
    only_incoming = F.col(f"c.{key}").isNull()

    cols = _output_columns(key, attrs)
    _check_not_older_than_current(joined.filter(in_both), attrs, effective)

    # Customers not in this snapshot stay as they are (no deletes from a partial feed).
    untouched = joined.filter(only_current).select("c.*").select(*cols)

    # Same tracked values: keep the version, refresh Type 1 attributes in place.
    type1 = [a for a in attrs if a not in tracked]
    refreshed = joined.filter(unchanged).select(
        *[F.col(f"i.{c}") if c in type1 else F.col(f"c.{c}") for c in cols]
    ).toDF(*cols)

    closed = (
        joined.filter(changed & (F.col("c.effective_from") < F.lit(effective)))
        .select("c.*")
        .withColumn("effective_to", F.lit(effective - timedelta(days=1)).cast("date"))
        .withColumn("is_current", F.lit(False))
        .select(*cols)
    )

    new_rows = joined.filter(changed | only_incoming).select("i.*").drop("row_hash")
    new_versions = _as_new_versions(new_rows.withColumn("row_hash", row_hash(tracked)), key, attrs, effective)

    return (
        history.select(*cols)
        .unionByName(untouched)
        .unionByName(refreshed)
        .unionByName(closed)
        .unionByName(new_versions)
    )


def merge_scd2_delta(
    spark, table_name: str, incoming: DataFrame, key: str, tracked: list[str], effective: date
) -> None:
    """SCD2 with a single Delta MERGE.

    Changed rows are staged twice: once with their key (to close the current row)
    and once with a null merge key (so they fall into NOT MATCHED and are inserted).
    A second change on the same day needs no new row, so it is staged only once.
    """
    from delta.tables import DeltaTable  # only available where Delta Lake is installed

    attrs = [c for c in incoming.columns if c != key]
    _check_unique_keys(incoming, key)
    incoming = incoming.withColumn("row_hash", row_hash(tracked))

    if not spark.catalog.tableExists(table_name):
        _as_new_versions(incoming, key, attrs, effective).write.format("delta").saveAsTable(table_name)
        return

    target = DeltaTable.forName(spark, table_name)
    current = target.toDF().filter("is_current").select(key, *attrs, "row_hash", "effective_from")
    joined = incoming.alias("i").join(current.alias("c"), key)
    _check_not_older_than_current(joined, attrs, effective)
    changed = joined.filter(F.col("i.row_hash") != F.col("c.row_hash"))
    new_versions = changed.filter(F.col("c.effective_from") < F.lit(effective)).select("i.*")
    no_key = F.lit(None).cast(incoming.schema[key].dataType)
    staged = new_versions.withColumn("_merge_key", no_key).unionByName(
        incoming.withColumn("_merge_key", F.col(key))
    )
    staged = (
        staged.withColumn("effective_from", F.lit(effective).cast("date"))
        .withColumn("customer_sk", surrogate_key(key))
    )

    type1 = [a for a in attrs if a not in tracked]
    insert_values = {c: f"s.{c}" for c in ["customer_sk", key, *attrs, "row_hash", "effective_from"]}
    insert_values.update({"effective_to": "CAST(NULL AS DATE)", "is_current": "true"})

    (
        target.alias("t")
        .merge(staged.alias("s"), f"t.{key} = s._merge_key AND t.is_current")
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash AND t.effective_from < s.effective_from",
            set={"is_current": "false", "effective_to": f"DATE'{effective - timedelta(days=1)}'"},
        )
        .whenMatchedUpdate(
            condition="t.row_hash <> s.row_hash",  # same day
            set={c: f"s.{c}" for c in [*attrs, "row_hash"]},
        )
        .whenMatchedUpdate(
            condition="t.row_hash = s.row_hash",
            set={c: f"s.{c}" for c in type1} or {"is_current": "t.is_current"},
        )
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
