"""Silver layer, step 2: link source records to one common customer id.

Matching rule: two records are the same customer when their cleaned full name
and date of birth are equal. Records missing either value are not matched and
get an id of their own, keyed on their source id, so they are never merged by
mistake.

Ids are stable across runs. A source record that already has an id keeps it, even
if the name or date of birth is corrected later. The crosswalk also keeps records
that are missing from the current run, so an id is never given to someone else.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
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


def assign_common_ids(
    customers: DataFrame, salt: str, previous_xref: DataFrame | None = None
) -> DataFrame:
    """Return the crosswalk: one row per source record ever seen with its common_customer_id.

    A record gets its id from, in order: its own previous id, a known record with
    the same match key, or the next free number.
    """
    keyed = customers if "match_key" in customers.columns else add_match_key(customers, salt)
    keyed = keyed.select(*SOURCE_KEY, "match_key")

    if previous_xref is None:
        previous_xref = keyed.limit(0).withColumn("common_customer_id", F.lit(None).cast("string"))
    max_num = previous_xref.select(
        F.max(F.substring("common_customer_id", len(ID_PREFIX) + 1, ID_DIGITS).cast("int"))
    ).first()[0]

    seen_before = keyed.join(previous_xref.select(*SOURCE_KEY, "common_customer_id"), SOURCE_KEY)
    not_in_this_run = previous_xref.join(keyed, SOURCE_KEY, "left_anti")
    known = seen_before.select(*XREF_COLUMNS).unionByName(not_in_this_run.select(*XREF_COLUMNS))

    known_keys = known.groupBy("match_key").agg(F.min("common_customer_id").alias("common_customer_id"))
    unseen = keyed.join(previous_xref, SOURCE_KEY, "left_anti")
    # Ordering by match_key keeps numbering deterministic between reruns of the same data.
    # The window has no partition, which is fine for customer-master volumes.
    new_keys = (
        unseen.select("match_key").distinct()
        .join(known_keys, "match_key", "left_anti")
        .withColumn("_n", F.row_number().over(Window.orderBy("match_key")) + F.lit(max_num or 0))
        .select("match_key", format_id(F.col("_n")).alias("common_customer_id"))
    )
    added = unseen.join(known_keys.unionByName(new_keys), "match_key").select(*XREF_COLUMNS)
    return known.unionByName(added)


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
