"""Silver layer, step 1: bring the three customer sources into one shape.

Rules:
- names: upper case, trimmed, single spaces
- mobile: 10-digit Indian mobile number, with +91 / 0 prefixes removed; anything else -> null
- email: lower case; values that don't look like an email -> null
- dates are parsed with each system's own format; unparseable values -> null

Parsing uses try_* functions so a bad value becomes null instead of failing the job
when ANSI mode is on (the default on Databricks serverless).
"""

from __future__ import annotations

import re

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

CUSTOMER_COLUMNS = [
    "source_system", "source_customer_id", "full_name", "dob", "mobile", "email",
    "address", "city", "updated_at", "_batch_id",
]

MOBILE_PATTERN = r"^[6-9][0-9]{9}$"
EMAIL_PATTERN = r"^[^@\s]+@[^@\s]+\.[a-z]{2,}$"


def clean_name(col: Column | str) -> Column:
    c = F.col(col) if isinstance(col, str) else col
    cleaned = F.upper(F.trim(F.regexp_replace(c, r"\s+", " ")))
    return F.when(cleaned == "", None).otherwise(cleaned)


def clean_mobile(col: Column | str) -> Column:
    c = F.col(col) if isinstance(col, str) else col
    digits = F.regexp_replace(c, r"[^0-9]", "")
    national = (
        F.when((F.length(digits) == 12) & digits.startswith("91"), F.substring(digits, 3, 10))
        .when((F.length(digits) == 11) & digits.startswith("0"), F.substring(digits, 2, 10))
        .otherwise(digits)
    )
    return F.when(national.rlike(MOBILE_PATTERN), national)


def clean_email(col: Column | str) -> Column:
    c = F.col(col) if isinstance(col, str) else col
    e = F.lower(F.trim(c))
    return F.when(e.rlike(EMAIL_PATTERN), e)


def clean_text(col: Column | str) -> Column:
    c = F.col(col) if isinstance(col, str) else col
    cleaned = F.upper(F.trim(F.regexp_replace(c, r"\s+", " ")))
    return F.when(cleaned == "", None).otherwise(cleaned)


def parse_date(col_name: str, fmt: str) -> Column:
    return F.to_date(parse_timestamp(col_name, fmt))


def parse_timestamp(col_name: str, fmt: str = "yyyy-MM-dd HH:mm:ss") -> Column:
    """Null unless the value has exactly the expected format. The shape is checked first
    because Spark can raise an error, even in try_to_timestamp, for values such as 1990-1-5
    that its old parser accepted."""
    shape = "^" + re.sub("[A-Za-z]", "[0-9]", fmt) + "$"
    return F.when(F.col(col_name).rlike(shape), F.expr(f"try_to_timestamp(`{col_name}`, '{fmt}')"))


def _latest_per_customer(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("source_system", "source_customer_id").orderBy(
        F.col("updated_at").desc_nulls_last()
    )
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def standardize_core(df: DataFrame) -> DataFrame:
    return df.select(
        F.lit("CORE").alias("source_system"),
        F.trim("cust_no").alias("source_customer_id"),
        clean_name("full_name").alias("full_name"),
        parse_date("dob", "yyyy-MM-dd").alias("dob"),
        clean_mobile("mobile").alias("mobile"),
        clean_email("email").alias("email"),
        clean_text("address").alias("address"),
        F.initcap(F.trim("city")).alias("city"),
        parse_timestamp("updated_at").alias("updated_at"),
        "_batch_id",
    )


def standardize_cards(df: DataFrame) -> DataFrame:
    return df.select(
        F.lit("CARDS").alias("source_system"),
        F.trim("card_cust_id").alias("source_customer_id"),
        clean_name(F.concat_ws(" ", "first_name", "last_name")).alias("full_name"),
        parse_date("birth_date", "dd-MM-yyyy").alias("dob"),
        clean_mobile("phone").alias("mobile"),
        clean_email("email_id").alias("email"),
        F.lit(None).cast("string").alias("address"),  # the cards system has no address
        F.initcap(F.trim("city")).alias("city"),
        parse_timestamp("updated_at").alias("updated_at"),
        "_batch_id",
    )


def standardize_loans(df: DataFrame) -> DataFrame:
    return df.select(
        F.lit("LOANS").alias("source_system"),
        F.trim("loan_cust_ref").alias("source_customer_id"),
        clean_name("customer_name").alias("full_name"),
        parse_date("date_of_birth", "yyyy/MM/dd").alias("dob"),
        clean_mobile("contact_no").alias("mobile"),
        clean_email("email").alias("email"),
        clean_text("address").alias("address"),
        F.initcap(F.trim("city")).alias("city"),
        parse_timestamp("updated_at").alias("updated_at"),
        "_batch_id",
    )


def standardize_customers(bronze: dict[str, DataFrame]) -> DataFrame:
    """Union the three customer sources and keep the latest record per source id."""
    unified = (
        standardize_core(bronze["core_banking_customers"])
        .unionByName(standardize_cards(bronze["cards_customers"]))
        .unionByName(standardize_loans(bronze["loans_customers"]))
    )
    return _latest_per_customer(unified).select(*CUSTOMER_COLUMNS)


def contact_readability(bronze: dict[str, DataFrame]) -> DataFrame:
    """One row per source record: mobile and email are null where a value was sent but
    could not be read. Values that were never sent count as fine."""
    def ok(raw: str, cleaned: Column) -> Column:
        missing = F.coalesce(F.trim(raw), F.lit("")) == ""
        return F.when(missing | cleaned.isNotNull(), True)

    columns = [("core_banking_customers", "mobile", "email"), ("cards_customers", "phone", "email_id"),
               ("loans_customers", "contact_no", "email")]
    parts = [
        bronze[table].select(
            F.col("_source_system").alias("source_system"),
            ok(mobile, clean_mobile(mobile)).alias("mobile"),
            ok(email, clean_email(email)).alias("email"),
        )
        for table, mobile, email in columns
    ]
    return parts[0].unionByName(parts[1]).unionByName(parts[2])


def standardize_accounts(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("account_id").alias("account_id"),
        F.upper(F.trim("source_system")).alias("source_system"),
        F.trim("source_customer_id").alias("source_customer_id"),
        F.upper(F.trim("account_type")).alias("account_type"),
        F.expr("try_cast(balance AS DECIMAL(18,2))").alias("balance"),
        parse_date("opened_date", "yyyy-MM-dd").alias("opened_date"),
    )


def standardize_transactions(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("txn_id").alias("txn_id"),
        F.trim("account_id").alias("account_id"),
        parse_timestamp("txn_ts").alias("txn_ts"),
        F.expr("try_cast(amount AS DECIMAL(18,2))").alias("amount"),
        F.upper(F.trim("txn_type")).alias("txn_type"),
        F.upper(F.trim("channel")).alias("channel"),
    ).dropDuplicates(["txn_id"])


def upsert_transactions(history: DataFrame, batch: DataFrame) -> DataFrame:
    """Add a batch to the history. A transaction that is sent again replaces the old row."""
    return history.join(batch, "txn_id", "left_anti").unionByName(batch)
