from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from customer360.standardize import (
    CUSTOMER_COLUMNS,
    clean_email,
    clean_mobile,
    clean_name,
    parse_date,
    parse_timestamp,
    standardize_accounts,
    standardize_cards,
    standardize_customers,
    standardize_loans,
    standardize_transactions,
    upsert_transactions,
)


def _one(spark, value, fn):
    df = spark.createDataFrame([(value,)], "v string")
    return df.select(fn("v").alias("out")).first()["out"]


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("  priya   sharma ", "PRIYA SHARMA"),
        ("RAVI KUMAR", "RAVI KUMAR"),
        ("   ", None),
        (None, None),
    ],
)
def test_clean_name(spark, raw, expected):
    assert _one(spark, raw, clean_name) == expected


@pytest.mark.parametrize(
    "raw, expected",
    [
        ("9876543210", "9876543210"),
        ("+91 98765 43210", "9876543210"),
        ("098765-43210", "9876543210"),
        ("919876543210", "9876543210"),
        ("5876543210", None),      # Indian mobiles start with 6-9
        ("98765", None),           # too short
        ("abc", None),
        (None, None),
    ],
)
def test_clean_mobile(spark, raw, expected):
    assert _one(spark, raw, clean_mobile) == expected


@pytest.mark.parametrize(
    "raw, expected",
    [
        (" Priya.Sharma@Gmail.COM ", "priya.sharma@gmail.com"),
        ("not-an-email", None),
        ("a@b", None),
        (None, None),
    ],
)
def test_clean_email(spark, raw, expected):
    assert _one(spark, raw, clean_email) == expected


def test_cards_record_is_mapped_to_common_shape(spark):
    df = spark.createDataFrame(
        [("CC10001", " PRIYA ", "sharma", "15-08-1994", "+91 98765 43210",
          "PRIYA.SHARMA@GMAIL.COM", "HYDERABAD", "2026-11-20 10:00:00", "b1")],
        "card_cust_id string, first_name string, last_name string, birth_date string, phone string,"
        " email_id string, city string, updated_at string, _batch_id string",
    )
    row = standardize_cards(df).first()
    assert row["source_system"] == "CARDS"
    assert row["full_name"] == "PRIYA SHARMA"
    assert row["dob"] == date(1994, 8, 15)
    assert row["mobile"] == "9876543210"
    assert row["email"] == "priya.sharma@gmail.com"
    assert row["address"] is None
    assert row["city"] == "Hyderabad"
    assert row["updated_at"] == datetime(2026, 11, 20, 10, 0, 0)


def test_bad_date_becomes_null_instead_of_failing(spark):
    df = spark.createDataFrame(
        [("LN-1", "RAVI  KUMAR", "31/31/1990", "09876543210", "r@x.com", "1, MG ROAD", "pune",
          "not a timestamp", "b1")],
        "loan_cust_ref string, customer_name string, date_of_birth string, contact_no string,"
        " email string, address string, city string, updated_at string, _batch_id string",
    )
    row = standardize_loans(df).first()
    assert row["dob"] is None
    assert row["updated_at"] is None
    assert row["full_name"] == "RAVI KUMAR"


def _bronze_customers(spark, core_rows, cards_rows=(), loans_rows=()):
    core = spark.createDataFrame(
        list(core_rows),
        "cust_no string, full_name string, dob string, mobile string, email string, address string,"
        " city string, updated_at string, _batch_id string",
    )
    cards = spark.createDataFrame(
        list(cards_rows),
        "card_cust_id string, first_name string, last_name string, birth_date string, phone string,"
        " email_id string, city string, updated_at string, _batch_id string",
    )
    loans = spark.createDataFrame(
        list(loans_rows),
        "loan_cust_ref string, customer_name string, date_of_birth string, contact_no string,"
        " email string, address string, city string, updated_at string, _batch_id string",
    )
    return {"core_banking_customers": core, "cards_customers": cards, "loans_customers": loans}


def test_standardize_customers_keeps_latest_record_per_source_id(spark):
    bronze = _bronze_customers(
        spark,
        [
            ("CB1", "Asha Rao", "1990-01-01", "9000000001", "a@x.com", "OLD", "Pune",
             "2025-01-01 00:00:00", "b1"),
            ("CB1", "Asha Rao", "1990-01-01", "9000000001", "a@x.com", "NEW", "Pune",
             "2026-01-01 00:00:00", "b1"),
            ("CB2", "Ravi Rao", "1991-01-01", "9000000002", "r@x.com", "X", "Pune",
             "2026-01-01 00:00:00", "b1"),
        ],
    )
    out = standardize_customers(bronze)
    assert out.columns == CUSTOMER_COLUMNS
    assert out.count() == 2
    assert out.filter("source_customer_id = 'CB1'").first()["address"] == "NEW"


def test_standardize_customers_unions_all_sources(spark):
    bronze = _bronze_customers(
        spark,
        [("CB1", "Asha Rao", "1990-01-01", "9000000001", "a@x.com", "1, A", "Pune",
          "2026-01-01 00:00:00", "b1")],
        [("CC1", "asha", "RAO", "01-01-1990", "+91 90000 00001", "A@X.COM", "PUNE",
          "2026-01-01 00:00:00", "b1")],
        [("LN-1", "ASHA  RAO", "1990/01/01", "090000-00001", "a@x.com", "1, A", "Pune",
          "2026-01-01 00:00:00", "b1")],
    )
    out = standardize_customers(bronze)
    assert sorted(r["source_system"] for r in out.collect()) == ["CARDS", "CORE", "LOANS"]
    # After cleaning, the three records agree on the matching attributes.
    assert out.select("full_name", "dob", "mobile", "email").distinct().count() == 1


def test_accounts_are_typed_and_bad_balance_is_null(spark):
    df = spark.createDataFrame(
        [("ACC1", "core", "CB1", "savings", "1500.50", "2020-05-01"),
         ("ACC2", "LOANS", "LN-1", "HOME_LOAN", "abc", "2021-01-01")],
        "account_id string, source_system string, source_customer_id string, account_type string,"
        " balance string, opened_date string",
    )
    rows = {r["account_id"]: r for r in standardize_accounts(df).collect()}
    assert rows["ACC1"]["balance"] == Decimal("1500.50")
    assert rows["ACC1"]["source_system"] == "CORE"
    assert rows["ACC1"]["account_type"] == "SAVINGS"
    assert rows["ACC2"]["balance"] is None


def test_transactions_are_deduplicated_on_txn_id(spark):
    df = spark.createDataFrame(
        [("T1", "ACC1", "2026-11-01 10:00:00", "100.00", "debit", "upi"),
         ("T1", "ACC1", "2026-11-01 10:00:00", "100.00", "debit", "upi"),
         ("T2", "ACC1", "2026-11-02 10:00:00", "50.25", "CREDIT", "ATM")],
        "txn_id string, account_id string, txn_ts string, amount string, txn_type string,"
        " channel string",
    )
    out = standardize_transactions(df)
    assert out.count() == 2
    assert out.filter(F.col("txn_id") == "T1").first()["txn_type"] == "DEBIT"


def test_upsert_transactions_keeps_history_and_replaces_resent_rows(spark):
    schema = "txn_id string, amount int"
    history = spark.createDataFrame([("T1", 10), ("T2", 20)], schema)
    batch = spark.createDataFrame([("T2", 25), ("T3", 30)], schema)
    rows = {r["txn_id"]: r["amount"] for r in upsert_transactions(history, batch).collect()}
    assert rows == {"T1": 10, "T2": 25, "T3": 30}


@pytest.mark.parametrize("raw", ["1990-1-5", "1990-01-05 00:00:00", "1990-02-30", "05-01-1990", ""])
def test_dates_in_another_format_become_null(spark, raw):
    df = spark.createDataFrame([(raw,)], "d string")
    assert df.select(parse_date("d", "yyyy-MM-dd").alias("x")).first()["x"] is None


def test_timestamp_with_milliseconds_becomes_null(spark):
    df = spark.createDataFrame([("2026-01-01 10:00:00.123",)], "t string")
    assert df.select(parse_timestamp("t").alias("x")).first()["x"] is None
