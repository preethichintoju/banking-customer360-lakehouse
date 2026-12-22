"""Gold layer: Customer 360 and a city summary for reporting.

Every number here is built from masked silver data plus accounts and transactions,
so the gold tables contain no raw PII.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

ACTIVITY_WINDOW_DAYS = 90
PREMIUM_DEPOSITS = 200_000
STANDARD_DEPOSITS = 50_000

CUSTOMER_360_COLUMNS = [
    "common_customer_id", "name_token", "mobile_masked", "email_masked", "city", "birth_year",
    "source_systems", "num_accounts", "account_types", "total_deposits", "loan_outstanding",
    "card_outstanding", "net_position", "txn_count_90d", "debit_amount_90d", "credit_amount_90d",
    "last_txn_ts", "customer_segment", "as_of_date",
]


def link_accounts(accounts: DataFrame, xref: DataFrame) -> DataFrame:
    """Attach common_customer_id to each account through the source crosswalk."""
    return accounts.join(
        xref.select("source_system", "source_customer_id", "common_customer_id"),
        ["source_system", "source_customer_id"],
        "left",
    )


def _account_summary(linked_accounts: DataFrame) -> DataFrame:
    """Loans arrive as negative balances. The cards system sends the amount owed as a
    positive number, so card balances must not be added to deposits."""
    balance = F.col("balance")
    is_card = F.col("account_type") == "CREDIT_CARD"
    zero = F.lit(0).cast("decimal(18,2)")
    return linked_accounts.filter("is_open").groupBy("common_customer_id").agg(
        F.count("account_id").alias("num_accounts"),
        F.array_sort(F.collect_set("account_type")).alias("account_types"),
        F.coalesce(F.sum(F.when(~is_card & (balance >= 0), balance)), zero).alias("total_deposits"),
        F.coalesce(F.sum(F.when(~is_card & (balance < 0), -balance)), zero).alias("loan_outstanding"),
        F.coalesce(F.sum(F.when(is_card, balance)), zero).alias("card_outstanding"),
    )


def _activity_summary(linked_accounts: DataFrame, transactions: DataFrame, as_of: date) -> DataFrame:
    start = as_of - timedelta(days=ACTIVITY_WINDOW_DAYS - 1)  # the as-of day counts too
    recent = transactions.filter(
        (F.col("txn_ts") >= F.lit(start).cast("timestamp"))
        & (F.col("txn_ts") < F.lit(as_of + timedelta(days=1)).cast("timestamp"))
    )
    return (
        recent.join(linked_accounts.select("account_id", "common_customer_id"), "account_id")
        .groupBy("common_customer_id")
        .agg(
            F.count("txn_id").alias("txn_count_90d"),
            F.sum(F.when(F.col("txn_type") == "DEBIT", F.col("amount"))).alias("debit_amount_90d"),
            F.sum(F.when(F.col("txn_type") == "CREDIT", F.col("amount"))).alias("credit_amount_90d"),
            F.max("txn_ts").alias("last_txn_ts"),
        )
    )


def build_customer_360(
    dim_customer: DataFrame,
    linked_accounts: DataFrame,
    transactions: DataFrame,
    as_of: date,
) -> DataFrame:
    current = dim_customer.filter("is_current").select(
        "common_customer_id", "name_token", "mobile_masked", "email_masked", "city", "birth_year",
        "source_systems",
    )
    zero = F.lit(0).cast("decimal(18,2)")
    out = (
        current.join(_account_summary(linked_accounts), "common_customer_id", "left")
        .join(_activity_summary(linked_accounts, transactions, as_of), "common_customer_id", "left")
        .fillna({"num_accounts": 0, "txn_count_90d": 0})
        .withColumn("account_types", F.coalesce("account_types", F.array().cast("array<string>")))
        .withColumn("total_deposits", F.coalesce("total_deposits", zero))
        .withColumn("loan_outstanding", F.coalesce("loan_outstanding", zero))
        .withColumn("card_outstanding", F.coalesce("card_outstanding", zero))
        .withColumn("debit_amount_90d", F.coalesce("debit_amount_90d", zero))
        .withColumn("credit_amount_90d", F.coalesce("credit_amount_90d", zero))
        .withColumn("net_position", F.expr("total_deposits - loan_outstanding - card_outstanding"))
        .withColumn(
            "customer_segment",
            F.when(F.col("total_deposits") >= PREMIUM_DEPOSITS, "PREMIUM")
            .when(F.col("total_deposits") >= STANDARD_DEPOSITS, "STANDARD")
            .otherwise("BASIC"),
        )
        .withColumn("as_of_date", F.lit(as_of).cast("date"))
    )
    return out.select(*CUSTOMER_360_COLUMNS)


def build_city_summary(customer_360: DataFrame) -> DataFrame:
    return (
        customer_360.groupBy("city")
        .agg(
            F.count("*").alias("customers"),
            F.sum("total_deposits").alias("total_deposits"),
            F.sum("loan_outstanding").alias("loan_outstanding"),
            F.sum("card_outstanding").alias("card_outstanding"),
            F.sum(F.when(F.col("customer_segment") == "PREMIUM", 1).otherwise(0)).alias("premium_customers"),
            F.round(F.avg("txn_count_90d"), 2).alias("avg_txn_count_90d"),
        )
        .orderBy(F.col("total_deposits").desc())
    )
