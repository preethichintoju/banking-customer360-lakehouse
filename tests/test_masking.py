import re
from datetime import date

import pytest

from customer360.masking import (
    MASKED_MOBILE_PATTERN,
    PII_COLUMNS,
    hash_token,
    mask_customers,
    mask_email,
    mask_mobile,
    validate_salt,
)

SALT = "test-salt-1234"
GOLDEN_SCHEMA = (
    "common_customer_id string, full_name string, dob date, mobile string, email string,"
    " address string, city string"
)


@pytest.fixture
def golden(spark):
    return spark.createDataFrame(
        [
            ("C360-00000001", "PRIYA SHARMA", date(1994, 8, 15), "9876543210",
             "priya.sharma@gmail.com", "12, MG ROAD, AMEERPET", "Hyderabad"),
            ("C360-00000002", "RAVI KUMAR", None, None, None, None, "Pune"),
        ],
        GOLDEN_SCHEMA,
    )


@pytest.mark.parametrize("bad", [None, "", "short"])
def test_salt_must_be_long_enough(bad):
    with pytest.raises(ValueError):
        validate_salt(bad)


def test_mask_customers_refuses_to_run_without_salt(golden):
    with pytest.raises(ValueError):
        mask_customers(golden, "")


def test_all_pii_columns_are_removed(golden):
    out = mask_customers(golden, SALT)
    assert not set(PII_COLUMNS) & set(out.columns)
    assert {"name_token", "mobile_masked", "email_masked", "address_token", "birth_year"} <= set(
        out.columns
    )


def test_masked_values_have_the_expected_format(golden):
    row = mask_customers(golden, SALT).filter("common_customer_id = 'C360-00000001'").first()
    assert row["mobile_masked"] == "XXXXXX3210"
    assert row["name_token"].startswith("N_") and len(row["name_token"]) == 14
    assert row["address_token"].startswith("A_")
    assert row["email_masked"].startswith("user_") and row["email_masked"].endswith("@masked.example")
    assert row["birth_year"] == 1994
    assert row["city"] == "Hyderabad"


def test_no_raw_value_survives_masking(golden):
    rows = mask_customers(golden, SALT).collect()
    text = " ".join(str(v) for r in rows for v in r.asDict().values())
    for raw in ["PRIYA", "SHARMA", "9876543210", "priya.sharma", "MG ROAD"]:
        assert raw not in text


def test_nulls_stay_null(golden):
    row = mask_customers(golden, SALT).filter("common_customer_id = 'C360-00000002'").first()
    assert row["mobile_masked"] is None
    assert row["email_masked"] is None
    assert row["address_token"] is None
    assert row["birth_year"] is None
    assert row["name_token"] is not None


def test_tokens_are_deterministic_so_tables_still_join(spark):
    df = spark.createDataFrame([("PRIYA SHARMA",), ("PRIYA SHARMA",), ("RAVI KUMAR",)], "n string")
    tokens = [r["t"] for r in df.select(hash_token("n", SALT, "N_").alias("t")).collect()]
    assert tokens[0] == tokens[1] != tokens[2]


def test_a_different_salt_gives_different_tokens(spark):
    df = spark.createDataFrame([("PRIYA SHARMA",)], "n string")
    a = df.select(hash_token("n", SALT, "N_").alias("t")).first()["t"]
    b = df.select(hash_token("n", "another-salt-99", "N_").alias("t")).first()["t"]
    assert a != b


def test_email_masking_ignores_case(spark):
    df = spark.createDataFrame([("Priya@Gmail.com",), ("priya@gmail.com",)], "e string")
    out = [r["m"] for r in df.select(mask_email("e", SALT).alias("m")).collect()]
    assert out[0] == out[1]


@pytest.mark.parametrize("mobile, expected", [("9876543210", "XXXXXX3210"), ("12345", None)])
def test_mask_mobile(spark, mobile, expected):
    df = spark.createDataFrame([(mobile,)], "m string")
    value = df.select(mask_mobile("m").alias("x")).first()["x"]
    assert value == expected
    if value:
        assert re.match(MASKED_MOBILE_PATTERN, value)
