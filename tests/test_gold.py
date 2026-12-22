from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from customer360.gold import (
    CUSTOMER_360_COLUMNS,
    build_city_summary,
    build_customer_360,
    link_accounts,
)

AS_OF = date(2026, 12, 1)
D = Decimal


@pytest.fixture
def dim(spark):
    return spark.createDataFrame(
        [
            ("C1", "N_1", "XXXXXX0001", "user_a@masked.example", "Pune", 1990, ["CARDS", "CORE"], True),
            ("C1", "N_1", "XXXXXX0001", "user_a@masked.example", "Mumbai", 1990, ["CORE"], False),
            ("C2", "N_2", None, None, "Pune", 1985, ["CORE"], True),
            ("C3", "N_3", None, None, "Chennai", None, ["LOANS"], True),
        ],
        "common_customer_id string, name_token string, mobile_masked string, email_masked string,"
        " city string, birth_year int, source_systems array<string>, is_current boolean",
    )


@pytest.fixture
def xref(spark):
    return spark.createDataFrame(
        [("CORE", "CB1", "k1", "C1"), ("CARDS", "CC1", "k1", "C1"), ("CORE", "CB2", "k2", "C2"),
         ("LOANS", "LN-3", "k3", "C3")],
        "source_system string, source_customer_id string, match_key string, common_customer_id string",
    )


@pytest.fixture
def accounts(spark):
    return spark.createDataFrame(
        [
            ("A1", "CORE", "CB1", "SAVINGS", D("150000.00"), date(2020, 1, 1), True),
            ("A2", "CARDS", "CC1", "CREDIT_CARD", D("60000.00"), date(2021, 1, 1), True),
            ("A3", "CORE", "CB2", "SAVINGS", D("10000.00"), date(2022, 1, 1), True),
            ("A4", "LOANS", "LN-3", "HOME_LOAN", D("-250000.00"), date(2023, 1, 1), True),
            ("A5", "CORE", "CB_UNKNOWN", "SAVINGS", D("5.00"), date(2023, 1, 1), True),
        ],
        "account_id string, source_system string, source_customer_id string, account_type string,"
        " balance decimal(18,2), opened_date date, is_open boolean",
    )


@pytest.fixture
def transactions(spark):
    return spark.createDataFrame(
        [
            ("T1", "A1", datetime(2026, 11, 20, 10), D("1000.00"), "DEBIT", "UPI"),
            ("T2", "A1", datetime(2026, 11, 25, 10), D("5000.00"), "CREDIT", "NETBANKING"),
            ("T3", "A2", datetime(2026, 12, 1, 23), D("200.00"), "DEBIT", "POS"),   # on as_of day
            ("T4", "A1", datetime(2026, 6, 1, 10), D("999.00"), "DEBIT", "ATM"),    # older than 90d
            ("T5", "A1", datetime(2026, 12, 2, 9), D("50.00"), "DEBIT", "UPI"),     # after as_of
        ],
        "txn_id string, account_id string, txn_ts timestamp, amount decimal(18,2), txn_type string,"
        " channel string",
    )


@pytest.fixture
def c360(dim, xref, accounts, transactions):
    out = build_customer_360(dim, link_accounts(accounts, xref), transactions, AS_OF)
    return {r["common_customer_id"]: r for r in out.collect()}


def test_one_row_per_current_customer_with_expected_columns(dim, xref, accounts, transactions):
    out = build_customer_360(dim, link_accounts(accounts, xref), transactions, AS_OF)
    assert out.columns == CUSTOMER_360_COLUMNS
    assert sorted(r["common_customer_id"] for r in out.collect()) == ["C1", "C2", "C3"]


def test_current_attributes_are_used(c360):
    assert c360["C1"]["city"] == "Pune"


def test_accounts_from_all_systems_roll_up_to_one_customer(c360):
    c1 = c360["C1"]
    assert c1["num_accounts"] == 2
    assert c1["account_types"] == ["CREDIT_CARD", "SAVINGS"]


def test_credit_card_balance_is_money_owed_not_a_deposit(c360):
    c1 = c360["C1"]
    assert c1["total_deposits"] == D("150000.00")
    assert c1["card_outstanding"] == D("60000.00")
    assert c1["loan_outstanding"] == D("0.00")
    assert c1["net_position"] == D("90000.00")
    assert c1["customer_segment"] == "STANDARD"


def test_loans_are_reported_as_outstanding_not_deposits(c360):
    c3 = c360["C3"]
    assert c3["total_deposits"] == D("0.00")
    assert c3["loan_outstanding"] == D("250000.00")
    assert c3["net_position"] == D("-250000.00")


def test_activity_only_counts_last_90_days_up_to_as_of(c360):
    c1 = c360["C1"]
    assert c1["txn_count_90d"] == 3
    assert c1["debit_amount_90d"] == D("1200.00")
    assert c1["credit_amount_90d"] == D("5000.00")
    assert c1["last_txn_ts"] == datetime(2026, 12, 1, 23)


def test_activity_window_is_exactly_90_days(dim, xref, accounts, spark):
    daily = [(f"T{i}", "A1", datetime(2026, 12, 1, 10) - timedelta(days=i), D("1.00"), "DEBIT", "UPI")
             for i in range(100)]
    txns = spark.createDataFrame(
        daily, "txn_id string, account_id string, txn_ts timestamp, amount decimal(18,2),"
        " txn_type string, channel string",
    )
    rows = build_customer_360(dim, link_accounts(accounts, xref), txns, AS_OF)
    assert rows.filter("common_customer_id = 'C1'").first()["txn_count_90d"] == 90


def test_customer_without_activity_gets_zeros_not_nulls(c360):
    c2 = c360["C2"]
    assert c2["txn_count_90d"] == 0
    assert c2["debit_amount_90d"] == D("0.00")
    assert c2["last_txn_ts"] is None
    assert c2["customer_segment"] == "BASIC"


def test_unmatched_account_has_no_customer(accounts, xref):
    linked = {r["account_id"]: r["common_customer_id"] for r in link_accounts(accounts, xref).collect()}
    assert linked["A5"] is None
    assert linked["A2"] == "C1"


def test_city_summary(dim, xref, accounts, transactions):
    c360 = build_customer_360(dim, link_accounts(accounts, xref), transactions, AS_OF)
    rows = {r["city"]: r for r in build_city_summary(c360).collect()}
    assert rows["Pune"]["customers"] == 2
    assert rows["Pune"]["premium_customers"] == 0
    assert rows["Pune"]["total_deposits"] == D("160000.00")
    assert rows["Pune"]["card_outstanding"] == D("60000.00")
    assert rows["Chennai"]["loan_outstanding"] == D("250000.00")
