"""Silver layer, step 2: link source records to one common customer id.

Matching rule: two records are the same customer when their cleaned full name
and date of birth are equal. Records missing either value are not matched and
get an id of their own, keyed on their source id, so they are never merged by
mistake.

Ids are stable across runs. A source record that already has an id keeps it, even
if the name or date of birth is corrected later. The exception is when only some of
a customer's records change: those no longer match the rest, so they are split off
rather than risk mixing two people. The crosswalk also keeps records
that are missing from the current run, so an id is never given to someone else.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from customer360.masking import validate_salt

ID_PREFIX = "C360-"
ID_DIGITS = 8
SOURCE_PRIORITY = {"CORE": 1, "LOANS": 2, "CARDS": 3}  # lower wins a tie
GOLDEN_ATTRIBUTES = ["full_name", "dob", "mobile", "email", "address", "city"]
SOURCE_KEY = ["source_system", "source_customer_id"]
XREF_COLUMNS = [*SOURCE_KEY, "match_key", "common_customer_id"]


def add_match_key(df: DataFrame, salt: str) -> DataFrame:
    """Salted, because a plain hash of name + date of birth could be looked up from a list of people."""
    salt = validate_salt(salt)
    matchable = F.col("full_name").isNotNull() & F.col("dob").isNotNull()
    person_key = F.sha2(F.concat_ws("|", F.lit(salt), F.col("full_name"), F.col("dob").cast("string")), 256)
    source_key = F.sha2(F.concat_ws("|", F.lit("SRC"), "source_system", "source_customer_id"), 256)
    return df.withColumn("match_key", F.when(matchable, person_key).otherwise(source_key))


def format_id(num_col):
    return F.concat(F.lit(ID_PREFIX), F.lpad(num_col.cast("string"), ID_DIGITS, "0"))


def source_priority() -> Column:
    pairs = [x for k, v in SOURCE_PRIORITY.items() for x in (F.lit(k), F.lit(v))]
    return F.create_map(*pairs)[F.col("source_system")]


def assign_common_ids(
    customers: DataFrame, salt: str, previous_xref: DataFrame | None = None
) -> DataFrame:
    """Return the crosswalk: one row per source record ever seen with its common_customer_id.

    A record gets its id from, in order: its own previous id, a known record with
    the same match key, or the next free number.
    """
    keyed = add_match_key(customers, salt).select(
        *SOURCE_KEY, "match_key",
        (F.col("full_name").isNotNull() & F.col("dob").isNotNull()).alias("_readable"),
    )

    if previous_xref is None:
        previous_xref = keyed.limit(0).withColumn("common_customer_id", F.lit(None).cast("string"))
    max_num = previous_xref.select(
        F.max(F.substring("common_customer_id", len(ID_PREFIX) + 1, ID_DIGITS).cast("int"))
    ).first()[0]

    previous = previous_xref.select(
        *SOURCE_KEY, F.col("match_key").alias("_old_key"), F.col("common_customer_id").alias("_old_id")
    )
    # One join and then windows only: joining the result back to itself several times
    # makes the query plan grow very quickly.
    records = (
        keyed.join(previous, SOURCE_KEY, "full_outer")
        .withColumn("_absent", F.col("match_key").isNull())
        # A name or birth date that can't be read today says nothing new, so keep the old key.
        .withColumn("match_key", F.when(F.col("_readable") | F.col("_old_key").isNull(), F.col("match_key"))
                    .otherwise(F.col("_old_key")))
        .withColumn("_changed", F.coalesce(F.col("match_key") != F.col("_old_key"), F.lit(False)))
        .withColumn("_priority", source_priority())
    )

    # Each id belongs to one match key: from a record in this run if there is one, preferably
    # unchanged. Records missing from this run keep their id until they come back.
    same_id = Window.partitionBy("_old_id")
    owner_key = F.min(F.struct("_absent", "_changed", "_priority", "match_key")).over(same_id)["match_key"]
    same_key = Window.partitionBy("match_key")
    resolved = (
        records.withColumn("_owner_key", owner_key)
        .withColumn("_owned_id", F.when(F.col("match_key") == F.col("_owner_key"), F.col("_old_id")))
        .withColumn("_kept_id", F.when(F.col("_absent"), F.col("_old_id")).otherwise(F.col("_owned_id")))
        .withColumn("_id", F.coalesce("_kept_id", F.min("_owned_id").over(same_key)))
    )

    # Number the keys that still have no id. Ordering by match_key keeps this deterministic
    # between reruns. The window has no partition, which is fine for customer-master volumes.
    unnumbered_first = Window.orderBy(F.col("_id").isNotNull(), "match_key")
    new_id = format_id(F.dense_rank().over(unnumbered_first) + F.lit(max_num or 0))
    return resolved.withColumn("common_customer_id", F.coalesce("_id", new_id)).select(*XREF_COLUMNS)


def build_golden_record(customers: DataFrame, xref: DataFrame) -> DataFrame:
    """One row per common customer, taking each attribute from the most recently
    updated source record that has a value for it (source priority breaks ties)."""
    linked = customers.join(
        xref.select("source_system", "source_customer_id", "common_customer_id"),
        ["source_system", "source_customer_id"],
    ).withColumn("_rank", -source_priority())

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
