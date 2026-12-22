"""Silver layer, step 2: link source records to one common customer id.

Matching rule: two records are the same customer when their cleaned full name
and date of birth are equal. Records missing either value are not matched and
get an id of their own, keyed on their source id, so they are never merged by
mistake.

Ids are stable across runs: pass the previous crosswalk and existing customers
keep their id, while new match keys are numbered after the current maximum.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from customer360.masking import validate_salt

ID_PREFIX = "C360-"
ID_DIGITS = 8
SOURCE_PRIORITY = {"CORE": 1, "LOANS": 2, "CARDS": 3}  # lower wins a tie
GOLDEN_ATTRIBUTES = ["full_name", "dob", "mobile", "email", "address", "city"]
XREF_COLUMNS = ["source_system", "source_customer_id", "match_key", "common_customer_id"]


def add_match_key(df: DataFrame, salt: str) -> DataFrame:
    """Salted, because a plain hash of name + date of birth could be looked up from a list of people."""
    salt = validate_salt(salt)
    matchable = F.col("full_name").isNotNull() & F.col("dob").isNotNull()
    person_key = F.sha2(F.concat_ws("|", F.lit(salt), F.col("full_name"), F.col("dob").cast("string")), 256)
    source_key = F.sha2(F.concat_ws("|", F.lit("SRC"), "source_system", "source_customer_id"), 256)
    return df.withColumn("match_key", F.when(matchable, person_key).otherwise(source_key))


def format_id(num_col):
    return F.concat(F.lit(ID_PREFIX), F.lpad(num_col.cast("string"), ID_DIGITS, "0"))


def assign_common_ids(
    customers: DataFrame, salt: str, previous_xref: DataFrame | None = None
) -> DataFrame:
    """Return the crosswalk: one row per source record with its common_customer_id."""
    keyed = customers if "match_key" in customers.columns else add_match_key(customers, salt)
    keys = keyed.select("match_key").distinct()

    if previous_xref is None:
        known = keys.limit(0).withColumn("common_customer_id", F.lit(None).cast("string"))
        start = 0
    else:
        known = previous_xref.select("match_key", "common_customer_id").distinct()
        max_num = known.select(
            F.max(F.substring("common_customer_id", len(ID_PREFIX) + 1, ID_DIGITS).cast("int"))
        ).first()[0]
        start = max_num or 0

    existing = keys.join(known, "match_key", "inner")
    # Ordering by match_key keeps numbering deterministic between reruns of the same data.
    # The window has no partition, which is fine for customer-master volumes.
    new = (
        keys.join(known, "match_key", "left_anti")
        .withColumn("_n", F.row_number().over(Window.orderBy("match_key")) + F.lit(start))
        .select("match_key", format_id(F.col("_n")).alias("common_customer_id"))
    )
    ids = existing.unionByName(new)
    return keyed.join(ids, "match_key", "left").select(*XREF_COLUMNS)


def build_golden_record(customers: DataFrame, xref: DataFrame) -> DataFrame:
    """One row per common customer, taking each attribute from the most recently
    updated source record that has a value for it (source priority breaks ties)."""
    priority = F.create_map(*[x for k, v in SOURCE_PRIORITY.items() for x in (F.lit(k), F.lit(v))])
    linked = customers.join(
        xref.select("source_system", "source_customer_id", "common_customer_id"),
        ["source_system", "source_customer_id"],
    ).withColumn("_rank", -priority[F.col("source_system")])

    def best(attr: str):
        ranked = F.when(
            F.col(attr).isNotNull(), F.struct(F.col("updated_at"), F.col("_rank"), F.col(attr).alias("v"))
        )
        return F.max(ranked)["v"].alias(attr)

    return linked.groupBy("common_customer_id").agg(
        *[best(a) for a in GOLDEN_ATTRIBUTES],
        F.array_sort(F.collect_set("source_system")).alias("source_systems"),
        F.count("*").alias("source_record_count"),
        F.max("updated_at").alias("last_updated_at"),
    )
