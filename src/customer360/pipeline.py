"""End-to-end pipeline: bronze -> silver -> gold -> data quality.

Each stage is a separate function so Databricks can run them as separate job
tasks; run_pipeline() chains them for local runs and tests.

    python -m customer360.pipeline --raw data/raw --out data/output --run-date 2026-12-01
"""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from customer360 import gold, quality
from customer360.bronze import ingest_all
from customer360.identity import assign_common_ids, build_golden_record
from customer360.masking import MASKED_MOBILE_PATTERN, mask_customers
from customer360.scd2 import apply_scd2, merge_scd2_delta
from customer360.standardize import (
    contact_readability,
    standardize_accounts,
    standardize_customers,
    standardize_transactions,
    upsert,
)
from customer360.storage import CatalogStore, LocalParquetStore, TableStore

log = logging.getLogger("customer360")

KEY = "common_customer_id"
SCD2_TRACKED = ["address_token", "city", "mobile_masked", "email_masked"]
MAX_UNREADABLE = 0.05  # share of values per source that may fail to parse
SALT_ENV_VAR = "CUSTOMER360_SALT"


def run_bronze(spark: SparkSession, store: TableStore, raw_dir: str, batch_id: str) -> None:
    for table, df in ingest_all(spark, raw_dir, batch_id).items():
        store.write(df, "bronze", table)
        log.info("bronze.%s written", table)


CUSTOMER_TABLES = ["core_banking_customers", "cards_customers", "loans_customers"]


def input_checks(store: TableStore) -> list[quality.CheckResult]:
    """Is this batch readable? Ids, address history and transactions are kept for good, so
    silver runs these before it adds anything to those tables."""
    bronze = {t: store.read("bronze", t) for t in [*CUSTOMER_TABLES, "accounts"]}
    clean = store.read("silver", "customers_clean")
    accounts = standardize_accounts(bronze["accounts"])
    txns = standardize_transactions(store.read("bronze", "transactions"))
    contacts = contact_readability(bronze)
    source = "source_system"
    return [
        # Customers and accounts are full snapshots, so an empty file is always wrong.
        *[quality.not_empty(df, f"bronze.{table}") for table, df in bronze.items()],
        quality.not_null(clean, "silver.customers_clean", ["source_customer_id"]),
        quality.not_null(accounts, "silver.accounts", ["account_id"]),
        quality.not_null(txns, "silver.transactions", ["txn_id", "account_id"]),
        quality.max_null_rate(
            clean, "silver.customers_clean", ["full_name", "dob", "updated_at"], MAX_UNREADABLE, by=source
        ),
        quality.max_null_rate(
            contacts, "silver.customers_clean", ["mobile", "email"], MAX_UNREADABLE, by=source
        ),
        quality.max_null_rate(
            accounts, "silver.accounts", ["balance", "opened_date"], MAX_UNREADABLE, by=source
        ),
        quality.max_null_rate(txns, "silver.transactions", ["txn_ts", "amount"], MAX_UNREADABLE),
    ]


def _source_customer_ids(store: TableStore) -> DataFrame:
    """Distinct customer ids per source system, straight from bronze."""
    return (
        store.read("bronze", "core_banking_customers").select("_source_system", F.trim("cust_no").alias("id"))
        .union(store.read("bronze", "cards_customers").select("_source_system", F.trim("card_cust_id")))
        .union(store.read("bronze", "loans_customers").select("_source_system", F.trim("loan_cust_ref")))
        .distinct()
    )


def run_silver(spark: SparkSession, store: TableStore, salt: str) -> None:
    bronze = {t: store.read("bronze", t) for t in CUSTOMER_TABLES}
    # Restricted table: cleaned but unmasked. Only the pipeline should read it.
    store.write(standardize_customers(bronze), "silver", "customers_clean")
    customers = store.read("silver", "customers_clean")
    quality.assert_passed(input_checks(store))

    previous_xref = store.read("silver", "customer_xref") if store.exists("silver", "customer_xref") else None
    xref = assign_common_ids(customers, salt, previous_xref)
    store.write(xref, "silver", "customer_xref")

    golden = build_golden_record(customers, store.read("silver", "customer_xref"))
    store.write(mask_customers(golden, salt), "silver", "customers_masked")

    # Accounts missing from the snapshot are closed. They are kept so that their earlier
    # transactions still belong to a customer.
    accounts = standardize_accounts(store.read("bronze", "accounts")).withColumn("is_open", F.lit(True))
    if store.exists("silver", "accounts"):
        history = store.read("silver", "accounts").withColumn("is_open", F.lit(False))
        accounts = upsert(history, accounts, "account_id")
    store.write(accounts, "silver", "accounts")

    # Transactions arrive only as new rows.
    txns = standardize_transactions(store.read("bronze", "transactions"))
    if store.exists("silver", "transactions"):
        txns = upsert(store.read("silver", "transactions"), txns, "txn_id")
    store.write(txns, "silver", "transactions")
    log.info("silver written")


def run_gold(spark: SparkSession, store: TableStore, run_date: date) -> None:
    masked = store.read("silver", "customers_masked")
    if isinstance(store, CatalogStore):
        merge_scd2_delta(spark, store.table_name("gold", "dim_customer"), masked, KEY, SCD2_TRACKED, run_date)
    else:
        previous = store.read("gold", "dim_customer") if store.exists("gold", "dim_customer") else None
        store.write(apply_scd2(previous, masked, KEY, SCD2_TRACKED, run_date), "gold", "dim_customer")

    linked = gold.link_accounts(store.read("silver", "accounts"), store.read("silver", "customer_xref"))
    c360 = gold.build_customer_360(
        store.read("gold", "dim_customer"), linked, store.read("silver", "transactions"), run_date
    )
    store.write(c360, "gold", "customer_360")
    store.write(gold.build_city_summary(store.read("gold", "customer_360")), "gold", "city_summary")
    log.info("gold written")


def collect_quality_checks(store: TableStore) -> list[quality.CheckResult]:
    xref = store.read("silver", "customer_xref")
    clean = store.read("silver", "customers_clean")
    masked = store.read("silver", "customers_masked")
    accounts = store.read("silver", "accounts")
    open_accounts = accounts.filter("is_open")
    batch_ids = standardize_transactions(store.read("bronze", "transactions")).select("txn_id")
    txns = store.read("silver", "transactions").join(batch_ids, "txn_id", "left_semi")
    dim = store.read("gold", "dim_customer")
    c360 = store.read("gold", "customer_360")
    linked = gold.link_accounts(open_accounts, xref)
    current = dim.filter("is_current")

    return [
        *input_checks(store),
        # source to target
        quality.row_count_equal("silver.customers_clean", clean, _source_customer_ids(store)),
        quality.row_count_equal("silver.accounts", open_accounts, store.read("bronze", "accounts")),
        quality.row_count_equal("silver.transactions", txns, batch_ids),
        # keys and masking
        quality.not_null(xref, "silver.customer_xref", [KEY]),
        quality.unique(xref, "silver.customer_xref", ["source_system", "source_customer_id"]),
        # Two ids for one name and date of birth: may be the same person, needs a manual look.
        quality.unique(
            xref.select("match_key", KEY).distinct(), "silver.customer_xref", ["match_key"],
            severity=quality.WARN,
        ),
        quality.unique(masked, "silver.customers_masked", [KEY]),
        quality.matches_pattern(masked, "silver.customers_masked", "mobile_masked", MASKED_MOBILE_PATTERN),
        quality.no_raw_values(
            masked, ["name_token", "mobile_masked", "email_masked", "address_token"],
            clean, ["full_name", "mobile", "email", "address"], "silver.customers_masked",
        ),
        quality.unique(accounts, "silver.accounts", ["account_id"]),
        quality.referential_integrity(linked, KEY, current, KEY, "silver.accounts", severity=quality.WARN),
        quality.referential_integrity(txns, "account_id", accounts, "account_id", "silver.transactions"),
        quality.not_null(open_accounts, "silver.accounts", ["balance"], severity=quality.WARN),
        quality.not_null(txns, "silver.transactions", ["txn_ts", "amount"], severity=quality.WARN),
        quality.one_current_row_per_key(dim, KEY, "gold.dim_customer"),
        quality.valid_effective_dates(dim, "gold.dim_customer"),
        quality.row_count_equal("gold.customer_360", c360, current),
        quality.unique(c360, "gold.customer_360", [KEY]),
    ]


def run_quality(spark: SparkSession, store: TableStore, run_date: date) -> list[quality.CheckResult]:
    results = collect_quality_checks(store)
    store.write(quality.results_to_df(spark, results, run_date), "gold", "dq_results", mode="append")
    for r in results:
        log.info("%s %s %s: %s", "PASS" if r.passed else "FAIL", r.table, r.check, r.observed)
    quality.assert_passed(results)
    return results


def run_pipeline(
    spark: SparkSession,
    store: TableStore,
    raw_dir: str,
    run_date: date,
    salt: str,
    batch_id: str | None = None,
) -> list[quality.CheckResult]:
    batch_id = batch_id or run_date.strftime("%Y%m%d")
    run_bronze(spark, store, raw_dir, batch_id)
    run_silver(spark, store, salt)
    run_gold(spark, store, run_date)
    return run_quality(spark, store, run_date)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Run the Customer 360 pipeline locally")
    parser.add_argument("--raw", required=True, help="folder with the source CSV files")
    parser.add_argument("--out", required=True, help="folder for bronze/silver/gold output")
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args(argv)

    salt = os.environ.get(SALT_ENV_VAR)
    if not salt:
        parser.error(f"set the {SALT_ENV_VAR} environment variable (masking salt)")

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    from customer360.spark import get_spark

    spark = get_spark()
    run_date = datetime.strptime(args.run_date, "%Y-%m-%d").date()
    results = run_pipeline(spark, LocalParquetStore(spark, args.out), args.raw, run_date, salt)
    log.info("done: %d checks passed", sum(r.passed for r in results))


if __name__ == "__main__":
    main()
